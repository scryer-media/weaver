// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::num::NonZeroU32;

use weaver_rules::builder::{self, Comparison, Condition, Join, Model, Output, Problem};
use weaver_rules::job::{Job, JobFact, JobField, JobHead, Unmeasured};
use weaver_rules::{DiagnosticCode, Failure, Family, Observation, Scalar};
use weaver_server_rules_store::{
    ActionFilter, CandidateState, DryRunReason, JobId, Revision, RuleFamily, RuleId, RuleMode,
    RulesStoreError,
};

use super::{Bench, Entry, FakeSource, fact, limits, open_store, size};
use crate::judge::{NewSource, TryOutcome};
use crate::service::{EnableCounts, Health, RuleLimits, RulesError, StoredForm, UnconfirmedMode};

const LIMITS: RuleLimits = RuleLimits {
    max_actions_per_run: NonZeroU32::MIN,
    grace_seconds: 0,
};
const BIG: &str = "pause if input.job.size_bytes > 100";
const REFUSED: &str = "pause if input.job.weight > 100";

fn model(bytes: &str) -> Model<Job> {
    Model {
        join: Join::All,
        conditions: vec![Condition {
            entry: builder::Entry::Field(JobField::SizeBytes),
            comparison: Comparison::GreaterThan,
            value: bytes.to_owned(),
            values: Vec::new(),
        }],
        outputs: vec![Output {
            head: JobHead::Pause,
            value: String::new(),
            values: Vec::new(),
        }],
    }
}

fn rego(text: &str) -> NewSource {
    NewSource::Rego(text.to_owned())
}

fn codes(error: RulesError) -> Vec<DiagnosticCode> {
    match error {
        RulesError::Refused(diagnostics) => diagnostics.iter().map(|found| found.code()).collect(),
        error => panic!("not refused: {error:?}"),
    }
}

#[tokio::test]
async fn a_rule_is_made_from_a_form_and_saved_as_text_and_back() {
    let bench = Bench::new().await;
    bench.jobs().put(1, &[size(200)]);
    let row = bench
        .service
        .create("form".to_owned(), NewSource::Model(model("100")), LIMITS)
        .await
        .unwrap();
    assert_eq!((row.mode, row.revision), (RuleMode::DryRun, Revision(1)));
    let detail = bench.service.get(row.id).await.unwrap();
    assert_eq!(detail.form, StoredForm::Model(model("100")));
    let written = bench.service.check_model(model("100")).await.unwrap();
    assert_eq!(written.unwrap(), detail.rego);
    bench.settle().await;
    assert_eq!(bench.pairs(row.id).await, [(1, CandidateState::Matched)]);

    let saved = bench
        .service
        .save(row.id, row.revision, rego(BIG))
        .await
        .unwrap();
    assert_eq!(saved.revision, Revision(2));
    let detail = bench.service.get(row.id).await.unwrap();
    assert_eq!((detail.rego.as_str(), detail.form), (BIG, StoredForm::None));

    let saved = bench
        .service
        .save(row.id, saved.revision, NewSource::Model(model("300")))
        .await
        .unwrap();
    bench.settle().await;
    assert_eq!(bench.pairs(row.id).await, []);
    let detail = bench.service.get(row.id).await.unwrap();
    assert_eq!(detail.row, saved);
    assert_eq!(detail.form, StoredForm::Model(model("300")));
}

#[tokio::test]
async fn a_form_that_cannot_be_read_is_told_with_the_rule() {
    let bench = Bench::new().await;
    let row = bench
        .db(|store| {
            store
                .create_rule(
                    "odd",
                    RuleFamily::Job,
                    BIG.to_owned(),
                    [0; 32],
                    Some(vec![99]),
                    1,
                    0,
                    1,
                )
                .unwrap()
        })
        .await;
    let detail = bench.service.get(row.id).await.unwrap();
    assert!(matches!(detail.form, StoredForm::Unreadable(_)));
    assert_eq!(detail.rego, BIG);
}

#[tokio::test]
async fn a_refused_rule_stores_nothing() {
    let bench = Bench::new().await;
    let id = bench.add("kept", BIG).await.id;
    let before = bench.store.writes();
    let refused = bench
        .service
        .create("bad".to_owned(), rego(REFUSED), LIMITS)
        .await
        .unwrap_err();
    assert_eq!(codes(refused), [DiagnosticCode::UnknownField]);
    let refused = bench
        .service
        .save(id, Revision(1), rego("pause if {"))
        .await
        .unwrap_err();
    assert_eq!(codes(refused), [DiagnosticCode::Syntax]);
    let refused = bench
        .service
        .create("form".to_owned(), NewSource::Model(model("many")), LIMITS)
        .await
        .unwrap_err();
    let RulesError::Form(problems) = refused else {
        panic!("not a problem of the form: {refused:?}");
    };
    assert_eq!(problems.conditions[0].problem, Problem::NotANumber);
    assert_eq!(bench.store.writes(), before);
    assert_eq!(bench.rule(id).await.revision, Revision(1));
}

#[tokio::test]
async fn a_new_rule_cannot_name_a_package_it_may_not_get() {
    let bench = Bench::new().await;
    let naming = |id: u32| {
        format!(
            "large if input.job.size_bytes > 100\n\
             pause if data.weaver.job.rule_{id}.large"
        )
    };
    for id in [0, 1, u32::MAX] {
        let refused = bench
            .service
            .create("own".to_owned(), rego(&naming(id)), LIMITS)
            .await
            .unwrap_err();
        assert_eq!(codes(refused), [DiagnosticCode::OutsideData], "rule {id}");
    }
    // Once it has an id, it may.
    let id = bench.add("own", BIG).await.id;
    bench
        .service
        .save(id, Revision(1), rego(&naming(id.0)))
        .await
        .unwrap();
    bench.jobs().set(1, &[size(200)]);
    bench.settle().await;
    assert_eq!(bench.pairs(id).await, [(1, CandidateState::Matched)]);
    assert_eq!(
        bench.service.list().await.unwrap()[0].health,
        Health::Healthy
    );
}

#[tokio::test]
async fn a_save_puts_an_enabled_rule_back_to_a_dry_run() {
    let bench = Bench::new().await;
    let id = bench.add_enabled("big", BIG).await;
    let saved = bench
        .service
        .save(id, Revision(1), rego("pause if input.job.size_bytes > 50"))
        .await
        .unwrap();
    assert_eq!(
        (saved.mode, saved.dry_run_reason),
        (RuleMode::DryRun, Some(DryRunReason::Edited))
    );
    bench.jobs().set(1, &[size(200)]);
    bench.settle().await;
    assert_eq!(bench.actions.all(), []);
    let stale = bench.service.save(id, Revision(1), rego(BIG)).await;
    assert!(matches!(
        stale,
        Err(RulesError::Store(RulesStoreError::RevisionConflict {
            expected: Revision(1),
            found: Revision(2),
        }))
    ));
}

#[tokio::test]
async fn enabling_takes_the_counts_that_were_shown() {
    let bench = Bench::new().await;
    let private = Entry::Field(JobField::Private, Scalar::Bool(true));
    let goal = |met| fact(JobFact::SeedingGoalMet, Scalar::Bool(met));
    bench
        .jobs()
        .put(1, &[size(200), private.clone(), goal(false)]);
    bench.jobs().put(2, &[size(200), goal(true)]);
    bench.jobs().put(3, &[size(200)]);
    bench.jobs().put(4, &[size(1), private, goal(false)]);
    let id = bench.add("big", BIG).await.id;
    bench.settle().await;
    let counts = bench.service.enable_counts(id).await.unwrap();
    assert_eq!(
        counts,
        EnableCounts {
            revision: Revision(1),
            matches: 3,
            private: 1,
            short_of_goal: 1,
        }
    );

    bench.jobs().set(4, &[size(200)]);
    bench.settle().await;
    let moved = bench.service.confirm_enable(id, Revision(1), 3).await;
    assert!(matches!(
        moved,
        Err(RulesError::MatchesMoved { given: 3, found: 4 })
    ));
    bench
        .service
        .save(id, Revision(1), rego(BIG))
        .await
        .unwrap();
    bench.settle().await;
    let moved = bench.service.confirm_enable(id, Revision(1), 4).await;
    assert!(matches!(
        moved,
        Err(RulesError::RevisionMoved {
            given: Revision(1),
            found: Revision(2),
        })
    ));
    assert_eq!(bench.mode(id).await, RuleMode::DryRun);

    let row = bench
        .service
        .confirm_enable(id, Revision(2), 4)
        .await
        .unwrap();
    assert_eq!(row.mode, RuleMode::Enabled);
    let confirmed = row.confirmed.unwrap();
    assert_eq!((confirmed.revision, confirmed.count), (Revision(2), 4));
}

#[tokio::test]
async fn counts_go_over_every_page() {
    let bench = Bench::new().await;
    for job in 0..450 {
        bench.jobs().put(
            job,
            &[
                size(200),
                Entry::Field(JobField::Private, Scalar::Bool(true)),
            ],
        );
    }
    let id = bench.add("big", BIG).await.id;
    bench.settle().await;
    let counts = bench.service.enable_counts(id).await.unwrap();
    assert_eq!((counts.matches, counts.private), (450, 450));
}

#[tokio::test]
async fn a_rule_can_be_tried_on_a_job() {
    let bench = Bench::new().await;
    bench.jobs().put(
        1,
        &[
            size(200),
            Entry::Fact(
                JobFact::SwarmSeeds,
                Observation::Unknown(Unmeasured::NoTrackerAnswer),
            ),
        ],
    );
    let before = bench.store.writes();
    let tried = async |text: &str, job| bench.service.try_rule(rego(text), JobId(job)).await;
    let TryOutcome::Decided(decision) =
        tried("add_tags := [\"big\"] if input.job.size_bytes > 1", 1)
            .await
            .unwrap()
    else {
        panic!("not decided");
    };
    assert_eq!(&*decision.add_tags[0], "big");
    let outcome = bench
        .service
        .try_rule(NewSource::Model(model("300")), JobId(1))
        .await;
    assert_eq!(outcome.unwrap(), TryOutcome::NoMatch);
    assert_eq!(
        tried("pause if input.facts.swarm_seeds > 1", 1)
            .await
            .unwrap(),
        TryOutcome::Held(vec![(JobFact::SwarmSeeds, Unmeasured::NoTrackerAnswer)])
    );
    assert_eq!(
        tried("set_upload_limit := input.job.size_bytes / 0", 1)
            .await
            .unwrap(),
        TryOutcome::Failed(Failure::Runtime)
    );
    assert_eq!(tried(BIG, 2).await.unwrap(), TryOutcome::NoSuchJob);
    for job in [1, 2] {
        let refused = tried(REFUSED, job).await.unwrap_err();
        assert_eq!(codes(refused), [DiagnosticCode::UnknownField]);
    }
    assert_eq!(bench.store.writes(), before);
}

#[tokio::test]
async fn a_text_is_checked_without_being_stored() {
    let bench = Bench::new().await;
    let checked = bench.service.check_rego(BIG.to_owned()).await.unwrap();
    assert!(checked.unwrap().reads.fields.contains(&JobField::SizeBytes));
    let refused = bench.service.check_rego(REFUSED.to_owned()).await.unwrap();
    assert_eq!(refused.unwrap_err()[0].code(), DiagnosticCode::UnknownField);
    assert_eq!(bench.store.writes(), 0);
    assert!(!bench.service.templates().is_empty());
    let entries = Job::FIELDS.len() + Job::FACTS.len();
    assert_eq!(bench.service.schema().fields.len(), entries);
}

#[tokio::test]
async fn a_stored_rule_that_no_longer_passes_is_listed_as_refused() {
    let bench = Bench::new().await;
    bench
        .db(|store| {
            store
                .create_rule(
                    "bad",
                    RuleFamily::Job,
                    REFUSED.to_owned(),
                    [0; 32],
                    None,
                    1,
                    0,
                    1,
                )
                .unwrap()
        })
        .await;
    let good = bench.add("good", BIG).await.id;
    bench.jobs().set(1, &[size(200)]);
    bench.settle().await;
    let views = bench.service.list().await.unwrap();
    let Health::Refused(diagnostics) = &views[0].health else {
        panic!("not refused: {:?}", views[0].health);
    };
    assert_eq!(diagnostics[0].code(), DiagnosticCode::UnknownField);
    assert_eq!(views[1].health, Health::Healthy);
    assert_eq!(bench.pairs(good).await.len(), 1);
}

#[tokio::test]
async fn a_disabled_rule_judges_nothing_and_a_deleted_one_is_gone() {
    let bench = Bench::new().await;
    let id = bench.add_enabled("big", BIG).await;
    let service = &bench.service;
    let renamed = service.rename(id, "large".to_owned()).await.unwrap();
    assert_eq!(renamed.name, "large");
    let limits = RuleLimits {
        max_actions_per_run: NonZeroU32::new(9).unwrap(),
        grace_seconds: 5,
    };
    let row = service.set_limits(id, limits).await.unwrap();
    assert_eq!((row.max_actions_per_run, row.grace_seconds), (9, 5));
    let row = service
        .set_mode(id, UnconfirmedMode::Disabled)
        .await
        .unwrap();
    assert_eq!(row.mode, RuleMode::Disabled);
    bench.settle().await;
    bench.take_judged();
    bench.jobs().set(1, &[size(200)]);
    bench.settle().await;
    assert_eq!(bench.take_judged(), []);

    service.set_mode(id, UnconfirmedMode::DryRun).await.unwrap();
    bench.settle().await;
    assert_eq!(service.candidates(id, None, 10).await.unwrap().len(), 1);
    service.delete(id).await.unwrap();
    bench.settle().await;
    assert_eq!(service.list().await.unwrap(), []);
    assert!(matches!(
        service.get(id).await,
        Err(RulesError::Store(RulesStoreError::NotFound))
    ));
}

#[tokio::test]
async fn old_actions_are_pruned() {
    let bench = Bench::new().await;
    let id: RuleId = bench.add_enabled("big", BIG).await;
    bench.jobs().set(1, &[size(200)]);
    bench.settle().await;
    let filter = ActionFilter::Rule(id);
    let done = bench.service.actions(filter, None, 10).await.unwrap();
    assert_eq!(done.len(), 1);
    assert_eq!(bench.service.prune_actions(done[0].at_ms).await.unwrap(), 0);
    let past = done[0].at_ms + 1;
    assert_eq!(bench.service.prune_actions(past).await.unwrap(), 1);
    assert_eq!(bench.service.actions(filter, None, 10).await.unwrap(), []);
}

#[tokio::test]
async fn the_pass_ends_with_the_service() {
    let source = FakeSource::new(true);
    let bench = Bench::over(vec![source], open_store(), limits());
    bench.settle().await;
    let subscribed = bench.sources[0].signal.lock().unwrap().clone();
    drop(bench.service);
    subscribed.closed().await;
}

#[tokio::test]
async fn a_form_too_large_to_store_is_refused_when_it_is_checked() {
    let bench = Bench::new().await;
    let values = (0..32).map(|nth| format!("{nth:0>250}")).collect();
    let row = Condition {
        entry: builder::Entry::Field(JobField::Name),
        comparison: Comparison::IsOneOf,
        value: String::new(),
        values,
    };
    let form = Model {
        conditions: vec![row; 16],
        ..model("1")
    };
    let checked = bench.service.check_model(form.clone()).await;
    assert!(
        matches!(checked, Err(RulesError::FormTooLarge(_))),
        "{checked:?}"
    );
    let made = bench
        .service
        .create("wide".to_owned(), NewSource::Model(form), LIMITS)
        .await;
    assert!(matches!(made, Err(RulesError::FormTooLarge(_))));
    assert_eq!(bench.store.writes(), 0);
}
