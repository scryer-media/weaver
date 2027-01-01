// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The time a job must go on matching before an enabled rule acts on it.

use std::num::NonZeroU32;

use weaver_rules::job::{JobFact, Unmeasured};
use weaver_rules::{Observation, Scalar};
use weaver_server_rules_store::CandidateState::{Acted, Matched, Waiting};
use weaver_server_rules_store::{DryRunReason, RuleId, RuleMode};

use super::{Bench, Entry, planned, size};
use crate::ports::{Action, Planned};
use crate::service::{RuleLimits, UnconfirmedMode};

const BIG: &str = "add_tags := [\"big\"] if input.job.size_bytes > 100";
const GRACE_SECONDS: u32 = 60;
const GRACE_MS: i64 = 60_000;

fn big(rule: RuleId, job: u64) -> Planned {
    planned(rule, job, Action::AddTag("big".into()))
}

async fn add_enabled(bench: &Bench, rego: &str, cap: u32) -> RuleId {
    let id = bench.add_waiting("big", rego, cap, GRACE_SECONDS).await.id;
    bench.enable(id).await;
    id
}

#[tokio::test]
async fn a_rule_acts_when_the_wait_ends_though_the_job_is_still() {
    let bench = Bench::new().await;
    let id = add_enabled(&bench, BIG, 1_000).await;
    bench.jobs().set(1, &[size(200)]);
    bench.settle().await;
    let row = bench.candidates(id).await.remove(0);
    assert_eq!(
        (row.state, row.first_match_ms, row.due_ms),
        (Waiting, 1_000, Some(1_000 + GRACE_MS))
    );
    assert_eq!(bench.service.list().await.unwrap()[0].matches, 1);

    // A change of the job neither ends the wait nor begins it anew.
    bench.clock.set(999 + GRACE_MS);
    bench.jobs().set(1, &[size(300)]);
    bench.settle().await;
    assert_eq!(bench.actions.all(), []);
    assert_eq!(bench.candidates(id).await, [row]);

    bench.wait_out(1_000 + GRACE_MS).await;
    assert_eq!(bench.actions.all(), [big(id, 1)]);
    assert_eq!(bench.pairs(id).await, [(1, Acted)]);
    assert_eq!(bench.done().await[0].at_ms, 1_000 + GRACE_MS);
}

#[tokio::test]
async fn a_job_that_stops_matching_waits_anew() {
    let bench = Bench::new().await;
    let id = add_enabled(&bench, BIG, 1_000).await;
    bench.jobs().set(1, &[size(200)]);
    bench.settle().await;
    bench.clock.set(31_000);
    bench.jobs().set(1, &[size(1)]);
    bench.settle().await;
    assert_eq!(bench.pairs(id).await, []);
    bench.clock.set(41_000);
    bench.jobs().set(1, &[size(200)]);
    bench.settle().await;

    // The first wait would be over.
    bench.clock.set(40_999 + GRACE_MS);
    bench.jobs().set(1, &[size(300)]);
    bench.settle().await;
    assert_eq!(bench.actions.all(), []);
    bench.wait_out(41_000 + GRACE_MS).await;
    assert_eq!(bench.actions.all(), [big(id, 1)]);
}

#[tokio::test]
async fn a_restart_goes_on_with_a_wait() {
    let bench = Bench::new().await;
    bench.jobs().set(1, &[size(200)]);
    let id = bench.add_waiting("big", BIG, 1_000, GRACE_SECONDS).await.id;
    bench.settle().await;
    assert_eq!(bench.pairs(id).await, [(1, Matched)]);
    // The wait begins as the rule is enabled, not with the first match.
    bench.clock.set(5_000);
    bench.enable(id).await;
    let row = bench.candidates(id).await.remove(0);
    assert_eq!(
        (row.state, row.first_match_ms, row.due_ms),
        (Waiting, 1_000, Some(5_000 + GRACE_MS))
    );

    bench.clock.set(4_999 + GRACE_MS);
    let bench = bench.restart().await;
    bench.settle().await;
    assert_eq!(bench.actions.all(), []);
    assert_eq!(bench.candidates(id).await, [row]);
    bench.wait_out(5_000 + GRACE_MS).await;
    assert_eq!(bench.actions.all(), [big(id, 1)]);
}

#[tokio::test]
async fn waits_that_end_together_are_acted_on_within_the_cap() {
    let bench = Bench::new().await;
    let id = add_enabled(&bench, BIG, 1).await;
    for job in 1..=3 {
        bench.jobs().put(job, &[size(200)]);
    }
    bench.jobs().ring();
    bench.settle().await;
    bench.wait_out(1_000 + GRACE_MS).await;
    assert_eq!(
        bench.actions.calls(),
        [[big(id, 1)], [big(id, 2)], [big(id, 3)]]
    );
}

#[tokio::test]
async fn a_change_of_the_grace_holds_for_the_waits_there_are() {
    let bench = Bench::new().await;
    let id = add_enabled(&bench, BIG, 1_000).await;
    bench.jobs().set(1, &[size(200)]);
    bench.settle().await;
    let limits = |grace_seconds| RuleLimits {
        max_actions_per_run: NonZeroU32::MIN,
        grace_seconds,
    };
    bench.clock.set(11_000);
    bench.service.set_limits(id, limits(90)).await.unwrap();
    bench.settle().await;
    assert_eq!(bench.candidates(id).await[0].due_ms, Some(91_000));
    assert_eq!(bench.actions.all(), []);
    bench.service.set_limits(id, limits(0)).await.unwrap();
    bench.settle().await;
    assert_eq!(bench.actions.all(), [big(id, 1)]);
}

#[tokio::test]
async fn a_dry_run_drops_the_waits() {
    let bench = Bench::new().await;
    let id = add_enabled(&bench, BIG, 1_000).await;
    bench.jobs().set(1, &[size(200)]);
    bench.settle().await;
    bench
        .service
        .set_mode(id, UnconfirmedMode::DryRun)
        .await
        .unwrap();
    bench.settle().await;
    assert_eq!(bench.pairs(id).await, [(1, Matched)]);

    bench.clock.set(1_000 + GRACE_MS);
    bench.enable(id).await;
    assert_eq!(bench.actions.all(), []);
    assert_eq!(
        bench.candidates(id).await[0].due_ms,
        Some(1_000 + 2 * GRACE_MS)
    );
}

#[tokio::test]
async fn jobs_that_wait_count_toward_matching_too_much() {
    let bench = Bench::new().await;
    let id = add_enabled(&bench, BIG, 1_000).await;
    for job in 0..60 {
        bench.jobs().put(job, &[size(200)]);
        if job == 39 {
            bench.jobs().ring();
            bench.settle().await;
            assert_eq!(bench.mode(id).await, RuleMode::Enabled);
        }
    }
    bench.jobs().ring();
    bench.settle().await;
    let row = bench.rule(id).await;
    assert_eq!(
        (row.mode, row.dry_run_reason),
        (RuleMode::DryRun, Some(DryRunReason::MassMatch))
    );
    let matched: Vec<_> = (0..60).map(|job| (job, Matched)).collect();
    assert_eq!(bench.pairs(id).await, matched);

    bench.clock.set(1_000 + GRACE_MS);
    bench.jobs().set(0, &[size(300)]);
    bench.settle().await;
    assert_eq!(bench.actions.all(), []);
}

#[tokio::test]
async fn a_job_removed_while_it_waits_is_let_be() {
    let bench = Bench::new().await;
    let id = add_enabled(&bench, BIG, 1_000).await;
    bench.jobs().put(1, &[size(200)]);
    bench.jobs().set(2, &[size(1)]);
    bench.settle().await;
    bench.jobs().remove(1);
    bench.settle().await;
    assert_eq!(bench.pairs(id).await, []);
    let turns = bench.turns().len();
    bench.clock.set(1_000 + GRACE_MS);
    bench.jobs().set(2, &[size(2)]);
    bench.settle().await;
    assert_eq!(bench.turns().len(), turns + 1);
    assert_eq!(bench.actions.all(), []);
}

#[tokio::test]
async fn a_wait_that_ends_on_an_unknown_fact_is_over_once_it_is_known() {
    let bench = Bench::new().await;
    let id = add_enabled(
        &bench,
        "add_tags := [\"big\"] if input.facts.swarm_seeds > 5",
        1_000,
    )
    .await;
    let seeds = |value| Entry::Fact(JobFact::SwarmSeeds, value);
    let known = || seeds(Observation::Known(Scalar::Uint(6)));
    bench.jobs().set(1, &[known()]);
    bench.settle().await;
    bench.jobs().set(
        1,
        &[seeds(Observation::Unknown(Unmeasured::NoTrackerAnswer))],
    );
    bench.settle().await;
    bench.wait_out(1_000 + GRACE_MS).await;
    assert_eq!(bench.actions.all(), []);
    assert_eq!(bench.pairs(id).await, [(1, Waiting)]);
    bench.jobs().set(1, &[known()]);
    bench.settle().await;
    assert_eq!(bench.actions.all(), [big(id, 1)]);
}
