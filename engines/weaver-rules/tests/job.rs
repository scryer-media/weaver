// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! What a rule about a job may ask for, and the rules to start from.

use std::num::NonZeroU64;

use weaver_rules::builder::{
    Comparison, Entry, Model, Output, Problem, Problems, RowProblem, decode, encode, write,
};
use weaver_rules::job::{
    Hold, Job, JobDecision, JobFact, JobField, JobHead, JobKind, JobState, RateLimit, TemplateId,
    Unmeasured, templates,
};
use weaver_rules::{
    Failure, Family, Input, Observation, Outcome, OutputProblem, OutputProblemKind, Scalar,
    ScalarKind,
};

mod form;

use form::{ID, all, condition, decided, judge, judge_rego, list, output};

fn asked(outputs: Vec<Output<JobHead>>) -> Outcome<Job> {
    judge(&form(outputs), &private())
}

fn private() -> Input<Job> {
    let mut input = Input::new();
    input.field(JobField::Private, Scalar::Bool(true));
    input
}

/// A form that sets these outputs on a private job.
fn form(outputs: Vec<Output<JobHead>>) -> Model<Job> {
    let private = condition(Entry::Field(JobField::Private), Comparison::IsTrue, "");
    all(vec![private], outputs)
}

/// A rule as an operator may write it, past the checks of a form.
fn written(outputs: &str) -> Outcome<Job> {
    let rego = format!("private if input.job.private\n{outputs}");
    judge_rego(&rego, &private())
}

#[track_caller]
fn assert_refused(outputs: &str, head: JobHead) {
    let expected = OutputProblem {
        head,
        kind: OutputProblemKind::Refused,
    };
    match written(outputs) {
        Outcome::Failed(Failure::Output(found)) => assert_eq!(found, expected),
        _ => panic!("not refused"),
    }
}

#[test]
fn a_rule_asks_for_everything_at_once() {
    let decision = decided(asked(vec![
        list(JobHead::AddTags, &["b", " a ", "b"]),
        list(JobHead::RemoveTags, &["c"]),
        output(JobHead::SetUploadLimit, "1024"),
        output(JobHead::SetDownloadLimit, "0"),
        output(JobHead::Resume, ""),
        output(JobHead::StopSeeding, ""),
        output(JobHead::RunScript, "notify"),
        output(JobHead::SearchCrossSeeds, ""),
    ]));
    let expected = JobDecision {
        add_tags: vec!["b".into(), "a".into()],
        remove_tags: vec!["c".into()],
        upload_limit: Some(RateLimit::BytesPerSecond(NonZeroU64::new(1024).unwrap())),
        download_limit: Some(RateLimit::None),
        hold: Some(Hold::Resume),
        stop_seeding: true,
        run_script: Some("notify".into()),
        search_cross_seeds: true,
    };
    assert_eq!(decision, expected);
}

#[test]
fn a_job_told_to_pause_and_resume_pauses() {
    let decision = decided(written("pause if private\nresume if private"));
    let expected = JobDecision {
        hold: Some(Hold::Pause),
        ..JobDecision::default()
    };
    assert_eq!(decision, expected);
}

#[test]
fn a_tag_that_is_no_tag_or_goes_both_ways_is_refused() {
    assert_refused(r#"add_tags := ["ok", "a,b"] if private"#, JobHead::AddTags);
    assert_refused(r#"remove_tags := ["  "] if private"#, JobHead::RemoveTags);
    let both = r#"
add_tags := ["a", "b"] if private
remove_tags := ["b "] if private
"#;
    assert_refused(both, JobHead::RemoveTags);
}

#[test]
fn a_form_reports_what_a_job_would_refuse() {
    use Problem::*;
    let tags = |head, values: &[&str]| list(head, values);
    for (outputs, expected) in [
        (vec![tags(JobHead::AddTags, &["ok", " "])], vec![(0, Empty)]),
        (
            vec![tags(JobHead::RemoveTags, &["a,b"])],
            vec![(0, Unrepresentable)],
        ),
        (
            vec![tags(JobHead::AddTags, &["a,b", " "])],
            vec![(0, Empty)],
        ),
        (
            vec![
                tags(JobHead::RemoveTags, &["a", "b "]),
                tags(JobHead::AddTags, &["b"]),
            ],
            vec![(0, Duplicate)],
        ),
        (
            vec![
                output(JobHead::Resume, ""),
                output(JobHead::StopSeeding, ""),
                output(JobHead::Pause, ""),
            ],
            vec![(2, Duplicate)],
        ),
        // The form's own finding stands, and hides the row from the job.
        (
            vec![
                tags(JobHead::AddTags, &[]),
                tags(JobHead::RemoveTags, &["a"]),
                output(JobHead::Pause, ""),
                output(JobHead::Pause, ""),
                output(JobHead::Resume, ""),
            ],
            vec![(0, Empty), (3, Duplicate), (4, Duplicate)],
        ),
    ] {
        let expected = Problems {
            outputs: expected
                .into_iter()
                .map(|(row, problem)| RowProblem { row, problem })
                .collect(),
            ..Problems::default()
        };
        assert_eq!(write::<Job>(ID, &form(outputs)), Err(expected));
    }
}

#[test]
fn a_form_that_is_written_is_never_refused() {
    let lists: [&[&str]; 8] = [
        &["a"],
        &[" a ", "a"],
        &["b", "é"],
        &["a", "b"],
        &["a,b"],
        &[" "],
        &["\u{a0}"],
        &["\u{3000}b"],
    ];
    let mut forms = Vec::new();
    for add in lists {
        for remove in lists {
            forms.push(vec![
                list(JobHead::AddTags, add),
                list(JobHead::RemoveTags, remove),
            ]);
        }
    }
    for flags in [
        &[JobHead::Pause][..],
        &[JobHead::Resume],
        &[JobHead::Pause, JobHead::Resume],
    ] {
        forms.push(flags.iter().map(|head| output(*head, "")).collect());
    }
    for rate in ["0", "1", "1099511627776"] {
        forms.push(vec![
            output(JobHead::SetUploadLimit, rate),
            output(JobHead::SetDownloadLimit, rate),
        ]);
    }
    forms.push(vec![
        output(JobHead::RunScript, " "),
        output(JobHead::StopSeeding, ""),
    ]);

    let mut written = 0;
    for outputs in forms {
        let model = form(outputs);
        if write::<Job>(ID, &model).is_ok() {
            decided(judge(&model, &private()));
            written += 1;
        }
    }
    assert!(written > 10, "{written}");
}

#[test]
fn every_reason_is_read_back_from_its_code() {
    for reason in Unmeasured::ALL {
        assert_eq!(Unmeasured::parse(reason.as_str()), Some(reason));
    }
    assert_eq!(Unmeasured::parse("other"), None);
}

#[test]
fn every_output_is_listed_once() {
    let listed: Vec<_> = Job::HEADS.iter().map(|spec| spec.head).collect();
    assert_eq!(listed, JobHead::ALL);
}

#[test]
fn a_job_may_leave_out_facts_only_and_nothing_destroys() {
    assert!(Job::FIELDS.iter().all(|field| !field.missing));
    assert!(Job::FACTS.iter().all(|field| field.missing));
    assert!(Job::HEADS.iter().all(|head| !head.destructive));
}

/// A job every template asks something of.
fn job(kind: JobKind, state: JobState) -> Input<Job> {
    let mut input = Input::new();
    input.field(JobField::Kind, Scalar::Text(kind.as_str().into()));
    input.field(JobField::State, Scalar::Text(state.as_str().into()));
    input.field(JobField::Private, Scalar::Bool(true));
    input.field(JobField::AgeHours, Scalar::Uint(73));
    input.field(JobField::ProgressPercent, Scalar::Uint(99));
    input.fact(JobFact::Ratio, Observation::Known(Scalar::Float(2.0)));
    input.fact(
        JobFact::SeedingGoalMet,
        Observation::Known(Scalar::Bool(true)),
    );
    input.fact(JobFact::IdleHours, Observation::Known(Scalar::Uint(336)));
    input.fact(JobFact::PeersLeeching, Observation::Known(Scalar::Uint(0)));
    input
}

#[test]
fn every_template_is_a_sound_rule() {
    let expected = [
        (
            TemplateId::TagPrivate,
            (JobKind::Torrent, JobState::Queued),
            JobDecision {
                add_tags: vec!["private".into()],
                ..JobDecision::default()
            },
        ),
        (
            TemplateId::LimitUploadAfterRatio,
            (JobKind::Torrent, JobState::Queued),
            JobDecision {
                upload_limit: NonZeroU64::new(102_400).map(RateLimit::BytesPerSecond),
                ..JobDecision::default()
            },
        ),
        (
            TemplateId::StopIdleSeeds,
            (JobKind::Torrent, JobState::Seeding),
            JobDecision {
                stop_seeding: true,
                ..JobDecision::default()
            },
        ),
        (
            TemplateId::PauseStalled,
            (JobKind::Torrent, JobState::Stalled),
            JobDecision {
                hold: Some(Hold::Pause),
                ..JobDecision::default()
            },
        ),
        (
            TemplateId::TagFailedUploads,
            (JobKind::UsenetUpload, JobState::Failed),
            JobDecision {
                add_tags: vec!["upload-failed".into()],
                ..JobDecision::default()
            },
        ),
    ];
    assert_eq!(templates().len(), expected.len());
    for (template, (id, (kind, state), decision)) in templates().iter().zip(expected) {
        assert_eq!(template.id, id);
        let model = (template.model)();
        assert_eq!(
            decided(judge(&model, &job(kind, state))),
            decision,
            "{id:?}"
        );
    }
    let stalled = (templates()[3].model)();
    assert!(matches!(
        judge(&stalled, &job(JobKind::Torrent, JobState::Paused)),
        Outcome::NoMatch
    ));
}

#[test]
fn a_failed_download_is_no_failed_upload() {
    let failed = (templates()[4].model)();
    let stored = encode(&failed).unwrap();
    assert_eq!(decode(&stored).as_ref(), Ok(&failed));
    for (kind, state) in [
        (JobKind::Usenet, JobState::Failed),
        (JobKind::TorrentUpload, JobState::Failed),
        (JobKind::UsenetUpload, JobState::Posted),
    ] {
        let judged = judge(&failed, &job(kind, state));
        assert!(matches!(judged, Outcome::NoMatch), "{kind:?} {state:?}");
    }
}

#[test]
fn the_catalog_names_the_uploads() {
    let choices = |field: JobField| {
        let spec = Job::FIELDS.iter().find(|spec| spec.field == field);
        spec.unwrap().choices
    };
    for kind in ["usenet_upload", "torrent_upload"] {
        assert!(choices(JobField::Kind).contains(&kind), "{kind}");
    }
    for state in [
        "queued",
        "preparing",
        "posting",
        "checking",
        "paused",
        "held",
        "posted",
        "failed",
        "cancelled",
        "created",
    ] {
        assert!(choices(JobField::State).contains(&state), "{state}");
    }
    for (fact, kind) in [
        (JobFact::TotalArticles, ScalarKind::Uint),
        (JobFact::PostedArticles, ScalarKind::Uint),
        (JobFact::AcceptedArticles, ScalarKind::Uint),
        (JobFact::FailedTries, ScalarKind::Uint),
        (JobFact::Reposts, ScalarKind::Uint),
        (JobFact::Profile, ScalarKind::Text),
        (JobFact::ErrorCode, ScalarKind::Text),
    ] {
        let spec = Job::FACTS.iter().find(|spec| spec.field == fact).unwrap();
        assert_eq!(spec.kind, kind, "{fact:?}");
    }
}

#[test]
fn the_catalog_offers_the_texts_a_stored_rule_holds() {
    let choices = |fact: JobFact| {
        let spec = Job::FACTS.iter().find(|spec| spec.field == fact);
        spec.unwrap().choices
    };
    assert_eq!(choices(JobFact::Source), ["magnet", "metainfo"]);
    assert_eq!(choices(JobFact::Version), ["v1", "v2", "hybrid"]);
    assert_eq!(
        choices(JobFact::PausedBy),
        ["manual", "scheduled", "speed_test", "wifi"]
    );
    assert_eq!(
        choices(JobFact::TrackerStatuses),
        [
            "not_contacted",
            "working",
            "not_working",
            "tracker_error",
            "unreachable",
            "disabled",
            "unsupported",
        ]
    );
}
