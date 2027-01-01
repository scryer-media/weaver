// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::future::{Future, poll_fn};
use std::num::NonZeroU32;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::task::Poll;
use std::time::Duration;

use weaver_rules::job::{Job, JobFact, JobField, JobHead, RateLimit, Unmeasured};
use weaver_rules::{Failure, Family, Limits, Observation, OutputProblemKind, Scalar};
use weaver_server_db::persistence::sql_runtime::SqlRuntime;
use weaver_server_rules_store::{
    ActionKind, ActionResult, ActionValue, CandidateState, DryRunReason, JobId, RuleId, RuleMode,
};

use super::{Bench, Entry, FakeSource, Gate, fact, limits, open_store, planned, size, text};
use crate::judge::{JUDGE_CHUNK, NewSource};
use crate::pass::PASS_JOBS;
use crate::ports::Action;
use crate::service::{Health, UnconfirmedMode};

const BIG: &str = "add_tags := [\"big\"] if input.job.size_bytes > 100";

fn big(rule: RuleId, job: u64) -> crate::ports::Planned {
    planned(rule, job, Action::AddTag("big".into()))
}

use CandidateState::{Acted, Matched};

#[tokio::test]
async fn a_dry_run_records_a_match_and_drops_it_when_it_ends() {
    let bench = Bench::new().await;
    bench.jobs().put(1, &[size(200)]);
    bench.jobs().put(2, &[size(50)]);
    let id = bench.add("big", BIG).await.id;
    bench.settle().await;
    assert_eq!(bench.pairs(id).await, [(1, Matched)]);
    assert_eq!(bench.service.list().await.unwrap()[0].matches, 1);

    // Matching on changes nothing.
    let before = bench.store.writes();
    bench.jobs().set(1, &[size(300)]);
    bench.settle().await;
    assert_eq!(bench.store.writes(), before);
    assert_eq!(bench.candidates(id).await[0].first_match_ms, 1_000);

    bench.jobs().set(1, &[size(1)]);
    bench.settle().await;
    assert_eq!(bench.pairs(id).await, []);
    assert_eq!(bench.service.list().await.unwrap()[0].matches, 0);
    assert_eq!(bench.actions.all(), []);
    assert_eq!(bench.done().await, []);
}

#[tokio::test]
async fn an_enabled_rule_acts_once_for_each_time_a_job_starts_to_match() {
    let bench = Bench::new().await;
    let id = bench.add_enabled("big", BIG).await;
    bench.clock.set(5_000);
    bench.jobs().set(1, &[size(200)]);
    bench.settle().await;
    assert_eq!(bench.actions.all(), [big(id, 1)]);
    assert_eq!(bench.pairs(id).await, [(1, Acted)]);
    let done = bench.done().await;
    assert_eq!(done.len(), 1);
    assert_eq!((done[0].rule_id, done[0].job_id), (id, JobId(1)));
    assert_eq!(done[0].kind, ActionKind::AddTag);
    assert_eq!(done[0].value, ActionValue::Text("big".to_owned()));
    assert_eq!(
        (done[0].result, done[0].at_ms),
        (ActionResult::Applied, 5_000)
    );
    let listed = bench.service.list().await.unwrap();
    assert_eq!(listed[0].last_action_ms, Some(5_000));

    for bytes in [300, 400] {
        bench.jobs().set(1, &[size(bytes)]);
        bench.settle().await;
    }
    assert_eq!(bench.actions.all().len(), 1);

    bench.jobs().set(1, &[size(1)]);
    bench.settle().await;
    assert_eq!(bench.pairs(id).await, []);
    bench.jobs().set(1, &[size(200)]);
    bench.settle().await;
    assert_eq!(bench.actions.all(), [big(id, 1), big(id, 1)]);
    assert_eq!(bench.done().await.len(), 2);
}

// The jobs acted on, in order of their ids.
fn acted_on(bench: &Bench) -> Vec<u64> {
    let mut jobs: Vec<u64> = bench.actions.all().iter().map(|done| done.job.0).collect();
    jobs.sort_unstable();
    jobs
}

#[tokio::test]
async fn enabling_a_rule_acts_once_on_all_that_it_matched() {
    let bench = Bench::new().await;
    for job in 0..450 {
        bench.jobs().put(job, &[size(200)]);
    }
    bench.jobs().ring();
    let id = bench.add_capped("big", BIG, 40).await.id;
    bench.enable(id).await;
    assert_eq!(acted_on(&bench), (0..450).collect::<Vec<_>>());
    assert!(bench.actions.calls().iter().all(|call| call.len() <= 40));
    assert!(bench.turns().iter().all(|jobs| *jobs <= PASS_JOBS));
    assert_eq!(bench.mode(id).await, RuleMode::Enabled);
    let acted = bench
        .db(move |store| store.candidates_page(id, Some(JobId(400)), 200).unwrap())
        .await;
    assert_eq!(acted.len(), 49);
    assert!(acted.iter().all(|pair| pair.state == Acted));

    // Nor does it act again on them after another dry run.
    bench
        .service
        .set_mode(id, UnconfirmedMode::DryRun)
        .await
        .unwrap();
    bench.settle().await;
    assert!(
        bench
            .pairs(id)
            .await
            .iter()
            .all(|(_, state)| *state == Acted)
    );
    bench.enable(id).await;
    assert_eq!(bench.actions.all().len(), 450);
}

#[tokio::test]
async fn a_match_that_ended_before_its_turn_is_not_acted_on() {
    let bench = Bench::new().await;
    for job in 1..=3 {
        bench.jobs().put(job, &[size(200)]);
    }
    let id = bench.add_capped("big", BIG, 1).await.id;
    bench.settle().await;
    let gate = bench.actions.close_gate();
    bench.confirm(id).await;
    gate.begun.acquire().await.unwrap().forget();
    bench.jobs().set(2, &[size(1)]);
    gate.go_on.add_permits(1);
    bench.settle().await;
    assert_eq!(bench.actions.all(), [big(id, 1), big(id, 3)]);
    assert_eq!(bench.pairs(id).await, [(1, Acted), (3, Acted)]);
}

// Stops the service while a turn waits at `gate`, then lets that turn end.
async fn stop_during_turn(bench: &Bench, gate: &Gate) {
    let mut stopping = pin!(bench.service.shutdown());
    // The first poll tells the pass to stop.
    poll_fn(|cx| {
        assert!(stopping.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    gate.go_on.add_permits(1);
    stopping.await.unwrap();
}

#[tokio::test]
async fn a_restart_goes_on_with_what_was_left() {
    let bench = Bench::new().await;
    for job in 1..=5 {
        bench.jobs().put(job, &[size(200)]);
    }
    let id = bench.add_capped("big", BIG, 1).await.id;
    bench.settle().await;
    let gate = bench.actions.close_gate();
    bench.confirm(id).await;
    gate.begun.acquire().await.unwrap().forget();
    stop_during_turn(&bench, &gate).await;
    assert_eq!(bench.actions.all(), [big(id, 1)]);
    let mut pairs = vec![(1, Acted)];
    pairs.extend((2..=5).map(|job| (job, Matched)));
    assert_eq!(bench.pairs(id).await, pairs);

    let bench = bench.restart().await;
    bench.settle().await;
    assert_eq!(
        bench.actions.all(),
        [big(id, 2), big(id, 3), big(id, 4), big(id, 5)]
    );
}

#[tokio::test]
async fn what_is_owed_to_a_job_without_a_match_outlives_a_restart() {
    let bench = Bench::new().await;
    let id = bench.add_capped("big", BIG, 1).await.id;
    bench.enable(id).await;
    let gate = bench.actions.close_gate();
    bench.jobs().put(1, &[size(200)]);
    bench.jobs().set(2, &[size(200)]);
    gate.begun.acquire().await.unwrap().forget();
    stop_during_turn(&bench, &gate).await;
    assert_eq!(bench.pairs(id).await, [(1, Acted)]);
    let bench = bench.restart().await;
    bench.settle().await;
    assert_eq!(bench.actions.all(), [big(id, 2)]);
}

#[tokio::test]
async fn every_output_is_logged_with_its_own_result() {
    let bench = Bench::new().await;
    bench.actions.answer(2, ActionResult::NotApplicable);
    let rego = "pause if input.job.size_bytes > 100\n\
                set_upload_limit := 0 if input.job.size_bytes > 100";
    let id = bench.add_enabled("two", rego).await;
    bench.jobs().put(1, &[size(200)]);
    bench.jobs().set(2, &[size(200)]);
    bench.settle().await;
    let done: Vec<_> = bench
        .done()
        .await
        .into_iter()
        .map(|done| (done.job_id.0, done.kind, done.result))
        .collect();
    assert_eq!(
        done,
        [
            (1, ActionKind::SetUploadLimit, ActionResult::Applied),
            (1, ActionKind::Pause, ActionResult::Applied),
            (2, ActionKind::SetUploadLimit, ActionResult::NotApplicable),
            (2, ActionKind::Pause, ActionResult::NotApplicable),
        ]
    );
    assert_eq!(bench.pairs(id).await, [(1, Acted), (2, Acted)]);
}

#[tokio::test]
async fn a_rule_does_not_repeat_what_a_person_undid() {
    let bench = Bench::new().await;
    let rego = "pause if { input.job.size_bytes > 100; input.job.state != \"seeding\" }";
    let id = bench.add_enabled("hold", rego).await;
    bench
        .jobs()
        .set(1, &[size(200), text(JobField::State, "downloading")]);
    bench.settle().await;
    assert_eq!(bench.actions.all(), [planned(id, 1, Action::Pause)]);
    bench.jobs().set(1, &[text(JobField::State, "paused")]);
    bench.settle().await;
    bench.jobs().set(1, &[text(JobField::State, "downloading")]);
    bench.settle().await;
    assert_eq!(bench.actions.all().len(), 1);
    assert_eq!(bench.pairs(id).await, [(1, Acted)]);
}

// A change of a job, and the rules it has judged.
type Case<'c> = (&'c [Entry], &'c [RuleId]);

#[tokio::test]
async fn only_a_change_a_rule_reads_judges_it() {
    let bench = Bench::new().await;
    let by_size = bench.add("size", BIG).await.id;
    let by_upload = bench
        .add("upload", "pause if input.facts.uploaded_bytes > 1000000000")
        .await
        .id;
    let uploaded = |bytes| fact(JobFact::UploadedBytes, Scalar::Uint(bytes));
    bench
        .jobs()
        .set(1, &[size(1), uploaded(1), text(JobField::Name, "one")]);
    bench.settle().await;
    bench.take_judged();

    let cases: [Case<'_>; 4] = [
        (&[text(JobField::Name, "two")], &[]),
        (&[uploaded(2)], &[]),
        (&[uploaded(20 << 20)], &[by_upload]),
        (&[size(2)], &[by_size]),
    ];
    for (change, expected) in cases {
        bench.jobs().set(1, change);
        bench.settle().await;
        let judged: Vec<RuleId> = bench
            .take_judged()
            .into_iter()
            .map(|(_, rule)| rule)
            .collect();
        assert_eq!(judged, expected);
    }
}

#[tokio::test]
async fn the_first_rule_wins_and_a_pause_beats_a_resume() {
    let bench = Bench::new().await;
    let when = "if input.job.size_bytes > 100";
    let first = bench
        .add_enabled(
            "first",
            &format!("set_upload_limit := 10 {when}\nresume {when}\nadd_tags := [\"a\"] {when}"),
        )
        .await;
    let second = bench
        .add_enabled(
            "second",
            &format!(
                "set_upload_limit := 20 {when}\nset_download_limit := 5 {when}\n\
                 remove_tags := [\"a\", \"b\"] {when}"
            ),
        )
        .await;
    let third = bench
        .add_enabled(
            "third",
            &format!("set_download_limit := 6 {when}\npause {when}\nadd_tags := [\"b\"] {when}"),
        )
        .await;
    bench.jobs().set(1, &[size(200)]);
    bench.settle().await;
    let rate = |rate| RateLimit::BytesPerSecond(std::num::NonZeroU64::new(rate).unwrap());
    assert_eq!(
        bench.actions.all(),
        [
            planned(first, 1, Action::AddTag("a".into())),
            planned(first, 1, Action::SetUploadLimit(rate(10))),
            planned(second, 1, Action::RemoveTag("b".into())),
            planned(second, 1, Action::SetDownloadLimit(rate(5))),
            planned(third, 1, Action::Pause),
        ]
    );
    let owners: Vec<_> = bench.done().await.iter().map(|done| done.rule_id).collect();
    assert_eq!(owners, [first, first, second, second, third]);

    // The order is the operator's.
    bench.service.move_to(third, 0).await.unwrap();
    bench.jobs().set(2, &[size(200)]);
    bench.settle().await;
    let of_second: Vec<_> = bench.actions.all().split_off(5);
    assert_eq!(
        of_second,
        [
            planned(third, 2, Action::AddTag("b".into())),
            planned(third, 2, Action::SetDownloadLimit(rate(6))),
            planned(third, 2, Action::Pause),
            planned(first, 2, Action::AddTag("a".into())),
            planned(first, 2, Action::SetUploadLimit(rate(10))),
        ]
    );
}

#[tokio::test]
async fn jobs_past_the_cap_are_acted_on_in_later_turns() {
    let bench = Bench::new().await;
    for job in 100..400 {
        bench.jobs().put(job, &[size(1)]);
    }
    let id = bench.add_capped("big", BIG, 7).await.id;
    bench.enable(id).await;
    for job in 0..40 {
        bench.jobs().put(job, &[size(200)]);
    }
    bench.jobs().ring();
    bench.settle().await;
    let calls: Vec<usize> = bench.actions.calls().iter().map(Vec::len).collect();
    assert_eq!(calls, [7, 7, 7, 7, 7, 5]);
    let mut jobs: Vec<u64> = bench.actions.all().iter().map(|done| done.job.0).collect();
    jobs.sort_unstable();
    assert_eq!(jobs, (0..40).collect::<Vec<_>>());
    assert_eq!(bench.pairs(id).await.len(), 40);
}

#[tokio::test]
async fn a_capped_job_that_stops_matching_is_let_be() {
    let bench = Bench::new().await;
    let id = bench.add_capped("big", BIG, 1).await.id;
    bench.enable(id).await;
    let gate = bench.actions.close_gate();
    bench.jobs().put(1, &[size(200)]);
    bench.jobs().put(2, &[size(200)]);
    bench.jobs().put(3, &[size(200)]);
    bench.jobs().ring();
    // The first turn is under way, with jobs 2 and 3 past the cap.
    gate.begun.acquire().await.unwrap().forget();
    bench.jobs().set(2, &[size(1)]);
    bench.jobs().remove(3);
    gate.go_on.add_permits(1);
    bench.settle().await;
    assert_eq!(bench.actions.all(), [big(id, 1)]);
    assert_eq!(bench.pairs(id).await, [(1, Acted)]);
}

#[tokio::test]
async fn a_rule_that_matches_too_much_goes_back_to_a_dry_run() {
    let bench = Bench::new().await;
    for job in 0..199 {
        bench.jobs().put(job, &[size(1)]);
    }
    let id = bench.add_enabled("big", BIG).await;
    // Under fifty is never too much, and neither is a quarter.
    for job in 0..49 {
        bench.jobs().put(job, &[size(200)]);
    }
    bench.jobs().ring();
    bench.settle().await;
    assert_eq!(bench.mode(id).await, RuleMode::Enabled);
    assert_eq!(bench.actions.all().len(), 49);

    for job in 49..60 {
        bench.jobs().put(job, &[size(200)]);
    }
    bench.jobs().ring();
    bench.settle().await;
    let row = bench.rule(id).await;
    assert_eq!(
        (row.mode, row.dry_run_reason),
        (RuleMode::DryRun, Some(DryRunReason::MassMatch))
    );
    assert_eq!(bench.actions.all().len(), 49, "nothing of it is applied");
    let pairs = bench.pairs(id).await;
    assert_eq!(pairs.len(), 60);
    let matched = pairs.iter().filter(|(_, state)| *state == Matched).count();
    assert_eq!(matched, 11);

    // From here on it only records.
    bench.jobs().set(60, &[size(200)]);
    bench.settle().await;
    assert_eq!(bench.actions.all().len(), 49);
    assert_eq!(bench.pairs(id).await.len(), 61);
}

#[tokio::test]
async fn jobs_past_the_cap_count_toward_matching_too_much() {
    let bench = Bench::new().await;
    let id = bench.add_capped("big", BIG, 1).await.id;
    bench.enable(id).await;
    let gate = bench.actions.close_gate();
    for job in 0..40 {
        bench.jobs().put(job, &[size(200)]);
    }
    bench.jobs().ring();
    // The first turn acts on one, with the others past the cap.
    gate.begun.acquire().await.unwrap().forget();
    for job in 40..60 {
        bench.jobs().put(job, &[size(200)]);
    }
    bench.jobs().ring();
    gate.go_on.add_permits(1);
    bench.settle().await;
    let row = bench.rule(id).await;
    assert_eq!(
        (row.mode, row.dry_run_reason),
        (RuleMode::DryRun, Some(DryRunReason::MassMatch))
    );
    assert_eq!(bench.actions.all(), [big(id, 0)]);
    // Those past the cap are recorded all the same.
    let pairs = bench.pairs(id).await;
    assert_eq!(pairs.len(), 60);
    assert!(pairs[1..].iter().all(|(_, state)| *state == Matched));
}

#[tokio::test]
async fn a_match_past_the_cap_is_counted_once() {
    let bench = Bench::new().await;
    let id = bench.add_capped("big", BIG, 1).await.id;
    // Matches of the dry run, all but one past the cap at first. Counted twice
    // they would be too much.
    grow(&bench, 0..60).await;
    bench.enable(id).await;
    assert_eq!(bench.mode(id).await, RuleMode::Enabled);
    assert_eq!(acted_on(&bench), (0..60).collect::<Vec<_>>());
}

#[tokio::test]
async fn a_quarter_of_the_jobs_is_not_too_much() {
    let bench = Bench::new().await;
    for job in 0..200 {
        bench.jobs().put(job, &[size(1)]);
    }
    let id = bench.add_enabled("big", BIG).await;
    for job in 0..50 {
        bench.jobs().put(job, &[size(200)]);
    }
    bench.jobs().ring();
    bench.settle().await;
    assert_eq!(bench.mode(id).await, RuleMode::Enabled);
    assert_eq!(bench.actions.all().len(), 50);
}

// Has the jobs in `jobs` match, and waits until that is taken up.
async fn grow(bench: &Bench, jobs: std::ops::Range<u64>) {
    for job in jobs {
        bench.jobs().put(job, &[size(200)]);
    }
    bench.jobs().ring();
    bench.settle().await;
}

#[tokio::test]
async fn a_rule_may_match_what_it_was_confirmed_with_and_a_quarter_more() {
    let bench = Bench::new().await;
    for job in 0..200 {
        bench.jobs().put(job, &[size(1)]);
    }
    let id = bench.add("big", BIG).await.id;
    grow(&bench, 0..120).await;
    bench.enable(id).await;
    assert_eq!(bench.mode(id).await, RuleMode::Enabled);
    assert_eq!(acted_on(&bench), (0..120).collect::<Vec<_>>());

    grow(&bench, 120..169).await;
    assert_eq!(bench.mode(id).await, RuleMode::Enabled);
    assert_eq!(bench.actions.all().len(), 169);
    grow(&bench, 169..170).await;
    let row = bench.rule(id).await;
    assert_eq!(
        (row.mode, row.dry_run_reason),
        (RuleMode::DryRun, Some(DryRunReason::MassMatch))
    );
    assert_eq!(bench.actions.all().len(), 169);

    // Confirmed anew, it goes on from there.
    bench.enable(id).await;
    assert_eq!(bench.mode(id).await, RuleMode::Enabled);
    assert_eq!(acted_on(&bench), (0..170).collect::<Vec<_>>());
}

#[tokio::test]
async fn a_restart_counts_from_the_matches_it_finds() {
    let bench = Bench::new().await;
    for job in 0..250 {
        bench.jobs().put(job, &[size(1)]);
    }
    let id = bench.add("big", BIG).await.id;
    grow(&bench, 0..120).await;
    bench.enable(id).await;
    grow(&bench, 120..160).await;
    let bench = bench.restart().await;
    // Far over what was confirmed, not over what was there at the start.
    grow(&bench, 160..200).await;
    assert_eq!(bench.mode(id).await, RuleMode::Enabled);
    assert_eq!(bench.actions.all().len(), 40);
    grow(&bench, 200..215).await;
    assert_eq!(bench.mode(id).await, RuleMode::DryRun);
    assert_eq!(bench.actions.all().len(), 40);
}

#[tokio::test]
async fn a_restart_does_not_act_again() {
    let bench = Bench::new().await;
    let id = bench.add_enabled("big", BIG).await;
    bench.jobs().put(1, &[size(200)]);
    bench.jobs().set(2, &[size(200)]);
    bench.settle().await;
    assert_eq!(bench.actions.all().len(), 2);
    let bench = bench.restart().await;
    bench.settle().await;
    assert_eq!(bench.take_judged().len(), 2);
    assert_eq!(bench.actions.all(), []);
    assert_eq!(bench.pairs(id).await, [(1, Acted), (2, Acted)]);
}

#[tokio::test]
async fn matches_of_a_job_removed_while_stopped_go_at_the_start() {
    let bench = Bench::new().await;
    let id = bench.add("big", BIG).await.id;
    bench.jobs().put(1, &[size(200)]);
    bench.jobs().set(2, &[size(200)]);
    bench.settle().await;
    bench.service.shutdown().await.unwrap();
    // A source started anew does not know of the job at all.
    let source = FakeSource::new(true);
    source.put(2, &[size(200)]);
    let bench = Bench::over(vec![source], bench.store, limits());
    bench.settle().await;
    assert_eq!(bench.pairs(id).await, [(2, Matched)]);
}

#[tokio::test]
async fn a_wait_of_a_dry_run_is_taken_as_a_match() {
    let bench = Bench::new().await;
    let id = bench.add("big", BIG).await.id;
    bench.jobs().set(1, &[size(200)]);
    bench.settle().await;
    let mut waiting = bench.candidates(id).await[0].clone();
    waiting.state = CandidateState::Waiting;
    waiting.due_ms = Some(9_000);
    bench
        .db(move |store| store.put_candidates(&[waiting]).unwrap())
        .await;
    let bench = bench.restart().await;
    bench.settle().await;
    assert_eq!(bench.service.list().await.unwrap()[0].matches, 1);
    bench.jobs().set(1, &[size(1)]);
    bench.settle().await;
    assert_eq!(bench.pairs(id).await, []);
}

#[tokio::test]
async fn ten_thousand_jobs_and_twenty_rules_settle() {
    const JOBS: u64 = 10_000;
    let bench = Bench::new().await;
    for rule in 0..20 {
        let rego = format!("add_tags := [\"r{rule}\"] if input.job.size_bytes % 100 == {rule}");
        bench.add(&format!("r{rule}"), &rego).await;
    }
    bench.settle().await;
    for job in 0..JOBS {
        bench.jobs().put(
            job,
            &[size(job), fact(JobFact::UploadedBytes, Scalar::Uint(1))],
        );
    }
    bench.jobs().ring();
    bench.settle().await;
    let views = bench.service.list().await.unwrap();
    assert_eq!(views.len(), 20);
    assert!(views.iter().all(|view| view.matches == 100));
    let turns = bench.turns();
    assert!(turns.iter().all(|jobs| *jobs <= PASS_JOBS));
    assert_eq!(turns.iter().sum::<usize>(), JOBS as usize);
    assert_eq!(bench.take_judged().len(), JOBS as usize * 20);

    // A turn over jobs that did not really change writes nothing.
    let (writes, reads) = (bench.store.writes(), bench.store.reads());
    for job in 0..PASS_JOBS as u64 {
        bench
            .jobs()
            .put(job, &[fact(JobFact::UploadedBytes, Scalar::Uint(2))]);
    }
    bench.jobs().ring();
    bench.settle().await;
    assert_eq!(bench.turns().len(), turns.len() + 1);
    assert_eq!((bench.store.writes(), bench.store.reads()), (writes, reads));
    assert_eq!(bench.take_judged(), []);
}

#[tokio::test]
async fn a_turn_of_many_chunks_settles_each_job_by_its_own_answer() {
    let bench = Bench::new().await;
    let rego = "add_tags := [format_int(input.job.size_bytes, 10)] \
                if input.job.size_bytes % 7 == 3";
    let id = bench.add_enabled("own", rego).await;
    // Each third job keeps its size, so no rule is to judge it again.
    let moved: Vec<u64> = (0..)
        .filter(|job| job % 3 != 0)
        .take(JUDGE_CHUNK * 2 + 3)
        .collect();
    let jobs = moved[moved.len() - 1] + 1;
    assert!(jobs as usize <= PASS_JOBS);
    for job in 0..jobs {
        bench.jobs().put(job, &[size(0)]);
    }
    bench.jobs().ring();
    bench.settle().await;
    assert_eq!(bench.actions.all(), []);
    bench.take_judged();
    let turns = bench.turns().len();

    for job in 0..jobs {
        let bytes = if job % 3 == 0 { 0 } else { job };
        bench.jobs().put(job, &[size(bytes)]);
    }
    bench.jobs().ring();
    bench.settle().await;
    assert_eq!(bench.turns()[turns..], [jobs as usize]);
    let judged: Vec<_> = moved.iter().map(|job| (JobId(*job), id)).collect();
    assert_eq!(bench.take_judged(), judged);
    let matching: Vec<u64> = moved.into_iter().filter(|job| job % 7 == 3).collect();
    let expected: Vec<_> = matching
        .iter()
        .map(|job| planned(id, *job, Action::AddTag(job.to_string().into())))
        .collect();
    assert_eq!(bench.actions.calls(), [expected]);
    let acted: Vec<_> = matching.into_iter().map(|job| (job, Acted)).collect();
    assert_eq!(bench.pairs(id).await, acted);
}

#[tokio::test]
async fn a_turn_makes_one_write_of_each_kind() {
    let bench = Bench::new().await;
    bench.add_enabled("big", BIG).await;
    bench
        .add_enabled("small", "pause if input.job.size_bytes < 10")
        .await;
    for job in 0..40 {
        bench.jobs().put(job, &[size(200)]);
    }
    for job in 40..80 {
        bench.jobs().put(job, &[size(1)]);
    }
    for job in 80..200 {
        bench.jobs().put(job, &[size(50)]);
    }
    let before = bench.store.writes();
    bench.jobs().ring();
    bench.settle().await;
    assert_eq!(bench.actions.calls().len(), 1);
    assert_eq!(bench.store.writes() - before, 2);
}

#[tokio::test]
async fn the_matches_of_a_removed_job_go() {
    let bench = Bench::new().await;
    let one = bench.add("one", BIG).await.id;
    let off = bench.add("off", BIG).await.id;
    bench.jobs().put(1, &[size(200)]);
    bench.jobs().put(2, &[size(200)]);
    bench.jobs().set(3, &[size(1)]);
    bench.settle().await;
    bench
        .service
        .set_mode(off, UnconfirmedMode::Disabled)
        .await
        .unwrap();
    bench.settle().await;

    let before = bench.store.writes();
    bench.jobs().remove(3);
    bench.settle().await;
    assert_eq!(bench.store.writes(), before, "it matched nothing");
    bench.jobs().remove(1);
    bench.settle().await;
    assert_eq!(bench.store.writes(), before + 1);
    assert_eq!(bench.pairs(one).await, [(2, Matched)]);
    assert_eq!(bench.pairs(off).await, [(2, Matched)]);
}

#[tokio::test]
async fn nothing_is_judged_or_removed_until_every_source_is_ready() {
    let (torrents, queue) = (FakeSource::new(true), FakeSource::new(true));
    let bench = Bench::over(
        vec![Arc::clone(&torrents), Arc::clone(&queue)],
        open_store(),
        limits(),
    );
    let id = bench.add("big", BIG).await.id;
    torrents.set(1, &[size(200)]);
    queue.set(2, &[size(200)]);
    bench.settle().await;
    assert_eq!(bench.pairs(id).await, [(1, Matched), (2, Matched)]);
    bench.service.shutdown().await.unwrap();

    let loading = FakeSource::new(false);
    let bench = Bench::over(vec![torrents, Arc::clone(&loading)], bench.store, limits());
    bench.jobs().set(3, &[size(200)]);
    bench.settle().await;
    assert_eq!(bench.turns(), Vec::<usize>::new());
    assert_eq!(bench.pairs(id).await, [(1, Matched), (2, Matched)]);

    loading.put(2, &[size(200)]);
    loading.get_ready();
    bench.settle().await;
    assert_eq!(
        bench.pairs(id).await,
        [(1, Matched), (2, Matched), (3, Matched)]
    );
}

#[tokio::test]
async fn a_rule_held_by_an_unknown_fact_is_counted_and_writes_nothing() {
    let bench = Bench::new().await;
    let id = bench
        .add("seeds", "pause if input.facts.swarm_seeds > 5")
        .await
        .id;
    let seeds = |value| Entry::Fact(JobFact::SwarmSeeds, value);
    bench
        .jobs()
        .set(1, &[seeds(Observation::Known(Scalar::Uint(6)))]);
    bench.settle().await;
    assert_eq!(bench.pairs(id).await, [(1, Matched)]);
    let before = bench.store.writes();
    bench.jobs().set(
        1,
        &[seeds(Observation::Unknown(Unmeasured::NoTrackerAnswer))],
    );
    bench.settle().await;
    assert_eq!(bench.store.writes(), before);
    let view = bench.service.list().await.unwrap().remove(0);
    assert_eq!(view.held, [(Unmeasured::NoTrackerAnswer, 1)]);
    assert_eq!((view.matches, view.health), (1, Health::Healthy));
}

#[tokio::test]
async fn a_rule_out_of_time_is_tried_three_times_and_then_let_be() {
    // With no time at all, the first look at the clock is too late.
    let limits = Limits {
        eval_time: Duration::ZERO,
        timer_check_interval: NonZeroU32::MIN,
        ..Job::limits()
    };
    let bench = Bench::over(vec![FakeSource::new(true)], open_store(), limits);
    let digits = "[1, 2, 3, 4, 5, 6, 7, 8, 9]";
    let rego = format!(
        "pause if {{\n    n := count([1 | some a in {digits}; some b in {digits}; a != b])\n    \
         n + input.job.size_bytes > 100\n}}"
    );
    let id = bench.add("slow", &rego).await.id;
    // A turn is judged anew when the rules change during it.
    bench.settle().await;
    bench
        .jobs()
        .set(1, &[size(200), text(JobField::Name, "one")]);
    bench.settle().await;
    assert_eq!(bench.take_judged(), vec![(JobId(1), id); 3]);
    let failing = |count| Health::Failing {
        failure: Failure::TimeLimit,
        count,
    };
    let health = async || bench.service.list().await.unwrap().remove(0).health;
    assert_eq!(health().await, failing(1));

    bench.jobs().set(1, &[text(JobField::Name, "two")]);
    bench.settle().await;
    assert_eq!(bench.take_judged(), []);
    bench.jobs().set(1, &[size(201)]);
    bench.settle().await;
    assert_eq!(bench.take_judged().len(), 3);
    assert_eq!(health().await, failing(2));
    assert_eq!(bench.pairs(id).await, []);
}

#[tokio::test]
async fn a_failure_is_counted_and_leaves_a_match_as_it_is() {
    let bench = Bench::new().await;
    let id = bench
        .add("div", "set_upload_limit := 1000 / input.job.size_bytes")
        .await
        .id;
    let nul = bench
        .add(
            "nul",
            "add_tags := [\"a\\u0000b\"] if input.job.size_bytes > 0",
        )
        .await
        .id;
    bench.jobs().set(1, &[size(10)]);
    bench.settle().await;
    assert_eq!(bench.pairs(id).await, [(1, Matched)]);
    bench.jobs().set(1, &[size(0)]);
    bench.settle().await;
    assert_eq!(bench.pairs(id).await, [(1, Matched)]);
    let views = bench.service.list().await.unwrap();
    assert_eq!(
        views[0].health,
        Health::Failing {
            failure: Failure::Runtime,
            count: 1
        }
    );
    // A text that cannot be recorded is never applied.
    assert_eq!(bench.pairs(nul).await, []);
    let Health::Failing {
        failure: Failure::Output(problem),
        count: 1,
    } = views[1].health
    else {
        panic!("not a refused output: {:?}", views[1].health);
    };
    assert_eq!(
        (problem.head, problem.kind),
        (JobHead::AddTags, OutputProblemKind::Refused)
    );
}

#[tokio::test]
async fn a_rule_saved_while_it_acts_loses_its_match() {
    let bench = Bench::new().await;
    let id = bench.add_enabled("big", BIG).await;
    let revision = bench.rule(id).await.revision;
    let gate = bench.actions.close_gate();
    bench.jobs().set(1, &[size(200)]);
    gate.begun.acquire().await.unwrap().forget();
    let saved = bench
        .service
        .save(id, revision, NewSource::Rego(BIG.replace("100", "150")))
        .await
        .unwrap();
    gate.go_on.add_permits(1);
    bench.settle().await;
    assert_eq!(bench.actions.all(), [big(id, 1)]);
    let candidates = bench.candidates(id).await;
    assert_eq!(candidates.len(), 1);
    assert_eq!(
        (candidates[0].revision, candidates[0].state),
        (saved.revision, Matched)
    );
    // What was done under the old text stays on record.
    assert_eq!(bench.done().await[0].revision, revision);
}

#[tokio::test]
async fn a_rule_deleted_while_it_acts_takes_nothing_of_the_others() {
    let bench = Bench::new().await;
    let gone = bench
        .add_enabled("gone", "pause if input.job.size_bytes > 100")
        .await;
    let kept = bench.add_enabled("kept", BIG).await;
    let gate = bench.actions.close_gate();
    bench.jobs().set(1, &[size(200)]);
    gate.begun.acquire().await.unwrap().forget();
    bench.service.delete(gone).await.unwrap();
    gate.go_on.add_permits(1);
    bench.settle().await;
    assert_eq!(bench.pairs(kept).await, [(1, Acted)]);
    let owners: Vec<_> = bench.done().await.iter().map(|done| done.rule_id).collect();
    assert_eq!(owners, [kept]);
    assert_eq!(bench.actions.calls().len(), 1);
}

async fn rename_table(bench: &Bench, from: &str, to: &str) {
    let sql = format!("ALTER TABLE {from} RENAME TO {to}");
    bench
        .db(move |store| {
            let datastore = store.database().datastore();
            store
                .database()
                .run_sql_blocking(async move {
                    SqlRuntime::execute(datastore.write_exec(), &sql, &[]).await
                })
                .unwrap();
        })
        .await;
}

#[tokio::test]
async fn what_the_database_did_not_take_is_written_before_anything_else() {
    let bench = Bench::new().await;
    let id = bench.add_enabled("big", BIG).await;
    rename_table(&bench, "rule_actions", "rule_actions_away").await;
    bench.jobs().set(1, &[size(200)]);
    bench.settle().await;
    assert_eq!(bench.actions.all(), [big(id, 1)]);
    bench.jobs().set(2, &[size(200)]);
    bench.settle().await;
    assert_eq!(bench.actions.all(), [big(id, 1)], "nothing goes unrecorded");

    rename_table(&bench, "rule_actions_away", "rule_actions").await;
    bench.jobs().ring();
    bench.settle().await;
    assert_eq!(bench.actions.all(), [big(id, 1), big(id, 2)]);
    let done: Vec<_> = bench
        .done()
        .await
        .iter()
        .map(|done| done.job_id.0)
        .collect();
    assert_eq!(done, [1, 2]);
    assert_eq!(bench.pairs(id).await, [(1, Acted), (2, Acted)]);
}

#[tokio::test]
async fn the_pass_goes_on_when_a_source_falls_silent() {
    let (one, other) = (FakeSource::new(true), FakeSource::new(true));
    let bench = Bench::over(vec![one, other], open_store(), limits());
    let id = bench.add("big", BIG).await.id;
    bench.sources[0].set(1, &[size(200)]);
    bench.settle().await;
    bench.sources[0].go_silent();
    bench.sources[1].set(2, &[size(200)]);
    bench.settle().await;
    assert_eq!(bench.pairs(id).await, [(1, Matched), (2, Matched)]);
    // It does not keep the pass awake.
    let turns = bench.turns().len();
    bench.sources[1].set(3, &[size(200)]);
    bench.settle().await;
    assert_eq!(bench.turns().len(), turns + 1);
    assert_eq!(bench.pairs(id).await.len(), 3);
}

#[tokio::test]
async fn a_job_removed_while_a_rule_is_slow_on_it_is_let_be() {
    let no_time = Limits {
        eval_time: Duration::ZERO,
        timer_check_interval: NonZeroU32::MIN,
        ..Job::limits()
    };
    let bench = Bench::over(vec![FakeSource::new(true)], open_store(), no_time);
    bench
        .add(
            "slow",
            "pause if count([1 | some a in [1, 2, 3, 4]; a > input.job.size_bytes]) > 9",
        )
        .await;
    bench.settle().await;
    for job in 0..300 {
        bench.jobs().put(job, &[size(1)]);
    }
    bench.jobs().ring();
    for job in 0..300 {
        bench.jobs().remove(job);
    }
    // Settles, with nothing left to try.
    bench.settle().await;
    let judged = bench.take_judged().len();
    bench.jobs().set(1_000, &[size(1)]);
    bench.settle().await;
    assert!(
        bench
            .take_judged()
            .iter()
            .all(|(job, _)| *job == JobId(1_000))
    );
    assert!(judged <= 900);
}

#[tokio::test]
async fn counts_outlast_a_change_of_another_rule() {
    let bench = Bench::new().await;
    let failing = bench
        .add("div", "set_upload_limit := 1000 / input.job.size_bytes")
        .await
        .id;
    let held = bench
        .add("seeds", "pause if input.facts.swarm_seeds > 5")
        .await
        .id;
    let unknown = Entry::Fact(
        JobFact::SwarmSeeds,
        Observation::Unknown(Unmeasured::NoTrackerAnswer),
    );
    bench.jobs().set(1, &[size(0), unknown]);
    bench.settle().await;
    let counts = async || {
        let views = bench.service.list().await.unwrap();
        let failures = match views[0].health {
            Health::Failing { count, .. } => count,
            Health::Healthy | Health::Refused(_) => 0,
        };
        let holds = views[1].held.iter().map(|(_, count)| *count).sum::<u32>();
        (failures, holds)
    };
    assert_eq!(counts().await, (1, 1));
    // Every job is judged again when a rule changes, and counts again.
    bench.add("other", BIG).await;
    bench.settle().await;
    assert_eq!(counts().await, (2, 2));
    bench
        .service
        .set_mode(failing, UnconfirmedMode::Disabled)
        .await
        .unwrap();
    bench.settle().await;
    assert_eq!(counts().await, (0, 3));
    let text = NewSource::Rego("pause if input.facts.swarm_seeds > 6".to_owned());
    let revision = bench.rule(held).await.revision;
    bench.service.save(held, revision, text).await.unwrap();
    bench.settle().await;
    assert_eq!(counts().await, (0, 1));
}

const OLD: &str = "add_tags := [\"old\"] if input.job.age_hours > 48";

fn age(hours: u64) -> Entry {
    Entry::Field(JobField::AgeHours, Scalar::Uint(hours))
}

#[tokio::test]
async fn a_still_job_is_judged_by_its_hours_when_the_hour_changes() {
    let bench = Bench::new().await;
    let old = bench.add("old", OLD).await.id;
    let by_size = bench.add("big", BIG).await.id;
    bench.settle().await;
    for job in 0..250 {
        bench.jobs().put(job, &[size(200), age(1)]);
    }
    bench.jobs().put(250, &[size(200), age(48)]);
    bench.jobs().ring();
    bench.settle().await;
    assert_eq!(bench.pairs(old).await, []);
    bench.take_judged();
    let turns = bench.turns().len();

    // It grows older without a ring of its source.
    bench.jobs().put(250, &[age(49)]);
    let before = bench.store.writes();
    bench.clock.next_hour();
    bench.settle().await;
    assert_eq!(bench.pairs(old).await, [(250, Matched)]);
    // The others are looked at, not judged, and so is the other rule.
    assert_eq!(bench.take_judged(), [(JobId(250), old)]);
    assert_eq!(bench.turns()[turns..].iter().sum::<usize>(), 251);
    assert!(bench.turns().iter().all(|jobs| *jobs <= PASS_JOBS));
    assert_eq!(bench.store.writes(), before + 1);
    assert_eq!(bench.pairs(by_size).await.len(), 200, "a full page");

    // An hour in which nothing grew older writes nothing.
    bench.clock.next_hour();
    bench.settle().await;
    assert_eq!(bench.take_judged(), []);
    assert_eq!(bench.store.writes(), before + 1);
}

#[tokio::test]
async fn an_enabled_rule_acts_as_a_job_grows_old() {
    let bench = Bench::new().await;
    bench.jobs().set(1, &[age(48)]);
    let id = bench.add_enabled("old", OLD).await;
    bench.jobs().put(1, &[age(49)]);
    bench.clock.next_hour();
    bench.settle().await;
    let tag = planned(id, 1, Action::AddTag("old".into()));
    assert_eq!(bench.actions.all(), std::slice::from_ref(&tag));
    bench.jobs().put(1, &[age(50)]);
    bench.clock.next_hour();
    bench.settle().await;
    assert_eq!(bench.actions.all(), [tag]);
    assert_eq!(bench.pairs(id).await, [(1, Acted)]);
}

#[tokio::test]
async fn the_hour_asks_for_nothing_when_no_rule_reads_it() {
    let bench = Bench::new().await;
    bench.add("big", BIG).await;
    let old = bench.add("old", OLD).await.id;
    bench
        .service
        .set_mode(old, UnconfirmedMode::Disabled)
        .await
        .unwrap();
    bench.settle().await;
    bench.jobs().set(1, &[size(200), age(100)]);
    bench.settle().await;
    let counts = || {
        (
            bench.jobs().asked.load(Ordering::SeqCst),
            bench.store.reads(),
            bench.store.writes(),
            bench.turns().len(),
        )
    };
    let before = counts();
    bench.clock.next_hour();
    bench.settle().await;
    assert_eq!(counts(), before);
}

#[tokio::test]
async fn matches_of_jobs_no_source_has_go_after_the_first_sweep() {
    let (torrents, queue) = (FakeSource::new(true), FakeSource::new(true));
    let bench = Bench::over(vec![torrents, queue], open_store(), limits());
    let id = bench.add("big", BIG).await.id;
    for job in 0..450 {
        bench.sources[0].put(job, &[size(200)]);
    }
    bench.sources[0].ring();
    bench.sources[1].set(1_000, &[size(200)]);
    bench.settle().await;
    let count = async |bench: &Bench| {
        bench
            .db(|store| store.candidate_counts().unwrap())
            .await
            .into_iter()
            .find_map(|(rule, count)| (rule == id).then_some(count))
    };
    assert_eq!(count(&bench).await, Some(451));
    bench.service.shutdown().await.unwrap();

    let (torrents, queue) = (FakeSource::new(true), FakeSource::new(false));
    torrents.put(7, &[size(200)]);
    let bench = Bench::over(vec![torrents, queue], bench.store, limits());
    bench.sources[0].ring();
    bench.settle().await;
    assert_eq!(count(&bench).await, Some(451));

    let before = bench.store.writes();
    bench.sources[1].put(1_000, &[size(200)]);
    bench.sources[1].get_ready();
    bench.settle().await;
    assert_eq!(
        bench.pairs(id).await,
        [(7, Matched), (1_000, Matched)],
        "only the jobs that are left"
    );
    // A hundred jobs at a time.
    assert_eq!(bench.store.writes(), before + 5);
    assert_eq!(bench.service.list().await.unwrap()[0].matches, 2);
}

// Rules that agree on a script have it run once for a job, by the first of
// them, so no call holds a run twice. The match of each goes with it.
#[tokio::test]
async fn a_script_several_rules_decide_on_is_asked_for_once_for_a_job() {
    const RUN: &str = "run_script := \"notify\" if input.job.size_bytes > 100";
    let bench = Bench::new().await;
    let first = bench.add_enabled("first", RUN).await;
    let second = bench.add_enabled("second", RUN).await;
    bench.jobs().set(1, &[size(200)]);
    bench.jobs().set(2, &[size(300)]);
    bench.settle().await;
    let run = |job| planned(first, job, Action::RunScript("notify".into()));
    let mut asked = bench.actions.all();
    asked.sort_by_key(|planned| planned.job);
    assert_eq!(asked, [run(1), run(2)]);

    let mut acted = bench.actions.acted();
    acted.sort_by_key(|row| (row.rule_id, row.job_id));
    let given: Vec<_> = acted
        .iter()
        .map(|row| (row.rule_id, row.job_id, row.state))
        .collect();
    assert_eq!(
        given,
        [
            (first, JobId(1), Acted),
            (first, JobId(2), Acted),
            (second, JobId(1), Acted),
            (second, JobId(2), Acted),
        ]
    );
}
