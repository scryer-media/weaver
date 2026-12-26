// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::collections::BTreeSet;
use std::num::NonZeroU64;
use std::sync::Arc;

use weaver_rules::job::{Hold, Job, JobDecision, JobFact, JobField, RateLimit, Unmeasured};
use weaver_rules::{Family, Name, Observation, Reads, Scalar, ScalarKind};
use weaver_server_rules_store::{ActionKind, ActionValue, JobId};

use crate::facts::{Bucket, CATALOG, FactMask, JobFacts};
use crate::ledger::too_much;
use crate::plan::plan;
use crate::ports::Action;

#[test]
fn every_bucket_takes_the_kind_of_its_entry() {
    let takes = |bucket: Bucket, kind: ScalarKind| match bucket {
        Bucket::Exact => true,
        Bucket::Ratio => kind == ScalarKind::Float,
        Bucket::Bytes | Bucket::Speed | Bucket::Eta => kind == ScalarKind::Uint,
    };
    for spec in Job::FIELDS {
        assert!(takes(Bucket::of_field(spec.field), spec.kind), "{spec:?}");
    }
    for spec in Job::FACTS {
        assert!(takes(Bucket::of_fact(spec.field), spec.kind), "{spec:?}");
    }
}

#[test]
fn every_entry_in_hours_moves_with_the_hour() {
    fn hourly<N: Name>(name: &N) -> bool {
        name.name().ends_with("_hours")
    }
    let hours = Reads::<Job> {
        fields: JobField::ALL.into_iter().filter(hourly).collect(),
        facts: JobFact::ALL.into_iter().filter(hourly).collect(),
    };
    assert_eq!(FactMask::of(&hours), FactMask::HOURS);
}

type Value = Observation<Scalar, Unmeasured>;

fn printed(fact: JobFact, value: Value) -> Vec<u32> {
    let mut facts = JobFacts::new(JobId(1));
    facts.fact(fact, value);
    facts.prints(FactMask::ALL)
}

fn same(fact: JobFact, one: Scalar, other: Scalar) -> bool {
    printed(fact, Observation::Known(one)) == printed(fact, Observation::Known(other))
}

#[test]
fn a_print_moves_with_the_bucket() {
    use Scalar::{Float, Uint};
    const MIB: u64 = 1 << 20;
    assert!(same(JobFact::Ratio, Float(1.001), Float(1.004)));
    assert!(!same(JobFact::Ratio, Float(1.001), Float(1.011)));
    assert!(same(JobFact::UploadedBytes, Uint(1), Uint(16 * MIB)));
    assert!(!same(
        JobFact::UploadedBytes,
        Uint(16 * MIB),
        Uint(16 * MIB + 1)
    ));
    assert!(!same(JobFact::RemainingBytes, Uint(0), Uint(1)));
    assert!(same(JobFact::UploadBps, Uint(1), Uint(64 * 1024)));
    assert!(!same(
        JobFact::UploadBps,
        Uint(64 * 1024),
        Uint(64 * 1024 + 1)
    ));
    assert!(same(JobFact::EtaSeconds, Uint(61), Uint(120)));
    assert!(!same(JobFact::EtaSeconds, Uint(120), Uint(121)));
    assert!(!same(JobFact::Peers, Uint(4), Uint(5)));
}

#[test]
fn known_absent_and_each_unknown_print_apart() {
    let prints: BTreeSet<Vec<u32>> = [
        Observation::Known(Scalar::Uint(0)),
        Observation::Absent,
        Observation::Unknown(Unmeasured::NoTrackerAnswer),
        Observation::Unknown(Unmeasured::NotRead),
    ]
    .into_iter()
    .map(|value| printed(JobFact::Peers, value))
    .collect();
    assert_eq!(prints.len(), 4);
}

#[test]
fn an_entry_nobody_asked_for_prints_nothing() {
    let facts = JobFacts::new(JobId(1));
    assert_eq!(facts.prints(FactMask::EMPTY), vec![0; CATALOG]);
    assert!(facts.prints(FactMask::ALL).iter().all(|print| *print != 0));
}

#[test]
#[cfg(debug_assertions)]
#[should_panic(expected = "not of that kind in the catalog")]
fn a_value_of_the_wrong_kind_is_a_programmer_error() {
    JobFacts::new(JobId(1)).field(JobField::SizeBytes, Scalar::Bool(true));
}

#[test]
fn the_mask_covers_the_whole_catalog() {
    for field in JobField::ALL {
        assert!(FactMask::ALL.has_field(field));
        assert!(!FactMask::EMPTY.has_field(field));
    }
    for fact in JobFact::ALL {
        assert!(FactMask::ALL.has_fact(fact));
        assert!(!FactMask::EMPTY.has_fact(fact));
    }
}

#[test]
fn a_rule_matches_too_much_only_past_all_three_bounds() {
    // With nothing confirmed: fifty, and over a quarter of all.
    assert!(!too_much(49, 0, 100));
    assert!(too_much(50, 0, 199));
    assert!(!too_much(50, 0, 200));
    // Fifty more than confirmed, and over a quarter more.
    assert!(!too_much(149, 100, 200));
    assert!(too_much(150, 100, 200));
    assert!(!too_much(500, 400, 600));
    assert!(too_much(501, 400, 600));
    assert!(!too_much(150, 100, 600));
}

fn tags(tags: &[&str]) -> Vec<Arc<str>> {
    tags.iter().map(|tag| Arc::from(*tag)).collect()
}

fn rate(rate: u64) -> Option<RateLimit> {
    NonZeroU64::new(rate).map(RateLimit::BytesPerSecond)
}

#[test]
fn the_first_word_on_a_job_stands() {
    let decided = [
        (
            1,
            JobDecision {
                add_tags: tags(&["a"]),
                upload_limit: rate(10),
                hold: Some(Hold::Resume),
                run_script: Some("one".into()),
                ..JobDecision::default()
            },
        ),
        (
            2,
            JobDecision {
                remove_tags: tags(&["a", "b"]),
                upload_limit: rate(20),
                download_limit: Some(RateLimit::None),
                stop_seeding: true,
                search_cross_seeds: true,
                run_script: Some("one".into()),
                ..JobDecision::default()
            },
        ),
        (
            3,
            JobDecision {
                add_tags: tags(&["b", "c"]),
                download_limit: rate(30),
                hold: Some(Hold::Pause),
                stop_seeding: true,
                search_cross_seeds: true,
                run_script: Some("two".into()),
                ..JobDecision::default()
            },
        ),
    ];
    assert_eq!(
        plan(&decided),
        [
            (1, Action::AddTag("a".into())),
            (1, Action::SetUploadLimit(rate(10).unwrap())),
            (1, Action::RunScript("one".into())),
            (2, Action::RemoveTag("b".into())),
            (2, Action::SetDownloadLimit(RateLimit::None)),
            (2, Action::StopSeeding),
            (2, Action::SearchCrossSeeds),
            (3, Action::AddTag("c".into())),
            (3, Action::Pause),
            (3, Action::RunScript("two".into())),
        ]
    );
}

#[test]
fn an_action_is_recorded_with_the_value_its_kind_takes() {
    let text = |text: &str| ActionValue::Text(text.to_owned());
    let recorded: [(Action, (ActionKind, ActionValue)); 10] = [
        (Action::AddTag("a".into()), (ActionKind::AddTag, text("a"))),
        (
            Action::RemoveTag("a".into()),
            (ActionKind::RemoveTag, text("a")),
        ),
        (
            Action::SetUploadLimit(rate(7).unwrap()),
            (ActionKind::SetUploadLimit, ActionValue::Uint(7)),
        ),
        (
            Action::SetDownloadLimit(rate(8).unwrap()),
            (ActionKind::SetDownloadLimit, ActionValue::Uint(8)),
        ),
        (
            Action::SetDownloadLimit(RateLimit::None),
            (ActionKind::SetDownloadLimit, ActionValue::Uint(0)),
        ),
        (Action::Pause, (ActionKind::Pause, ActionValue::None)),
        (Action::Resume, (ActionKind::Resume, ActionValue::None)),
        (
            Action::StopSeeding,
            (ActionKind::StopSeeding, ActionValue::None),
        ),
        (
            Action::RunScript("s".into()),
            (ActionKind::RunScript, text("s")),
        ),
        (
            Action::SearchCrossSeeds,
            (ActionKind::SearchCrossSeeds, ActionValue::None),
        ),
    ];
    for (action, expected) in recorded {
        assert_eq!(<(ActionKind, ActionValue)>::from(action), expected);
    }
}
