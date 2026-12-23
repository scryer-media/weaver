// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! What a rule about a job may ask for, and the rules to start from.

use std::num::NonZeroU64;

use weaver_rules::builder::{Comparison, Output, Section};
use weaver_rules::job::{Hold, Job, JobDecision, RateLimit, Unmeasured, templates};
use weaver_rules::{
    Failure, Family, Input, Observation, Outcome, OutputProblem, OutputProblemKind, Scalar,
};

mod form;

use form::{all, condition, decided, judge, list, output};

fn asked(outputs: Vec<Output>) -> Outcome<Job> {
    let mut input = Input::new();
    input.field("private", Scalar::Bool(true));
    let private = condition(Section::Subject, "private", Comparison::IsTrue, "");
    judge(&all(vec![private], outputs), &input)
}

#[track_caller]
fn assert_refused(outputs: Vec<Output>, head: &'static str) {
    let expected = OutputProblem {
        head,
        kind: OutputProblemKind::Refused,
    };
    match asked(outputs) {
        Outcome::Failed(Failure::Output(found)) => assert_eq!(found, expected),
        _ => panic!("not refused"),
    }
}

#[test]
fn a_rule_asks_for_everything_at_once() {
    let decision = decided(asked(vec![
        list("add_tags", &["b", " a ", "b"]),
        list("remove_tags", &["c"]),
        output("set_upload_limit", "1024"),
        output("set_download_limit", "0"),
        output("resume", ""),
        output("stop_seeding", ""),
        output("run_script", "notify"),
    ]));
    let expected = JobDecision {
        add_tags: vec!["b".into(), "a".into()],
        remove_tags: vec!["c".into()],
        upload_limit: Some(RateLimit::BytesPerSecond(NonZeroU64::new(1024).unwrap())),
        download_limit: Some(RateLimit::None),
        hold: Some(Hold::Resume),
        stop_seeding: true,
        run_script: Some("notify".into()),
    };
    assert_eq!(decision, expected);
}

#[test]
fn a_job_told_to_pause_and_resume_pauses() {
    let decision = decided(asked(vec![output("pause", ""), output("resume", "")]));
    let expected = JobDecision {
        hold: Some(Hold::Pause),
        ..JobDecision::default()
    };
    assert_eq!(decision, expected);
}

#[test]
fn a_tag_that_is_no_tag_or_goes_both_ways_is_refused() {
    assert_refused(vec![list("add_tags", &["ok", "a,b"])], "add_tags");
    assert_refused(vec![list("remove_tags", &["  "])], "remove_tags");
    let both = vec![list("add_tags", &["a", "b"]), list("remove_tags", &["b "])];
    assert_refused(both, "remove_tags");
}

#[test]
fn every_reason_is_read_back_from_its_code() {
    for reason in Unmeasured::ALL {
        assert_eq!(Unmeasured::parse(reason.as_str()), Some(reason));
    }
    assert_eq!(Unmeasured::parse("other"), None);
}

#[test]
fn a_job_may_leave_out_facts_only_and_nothing_destroys() {
    assert!(Job::FIELDS.iter().all(|field| !field.missing));
    assert!(Job::FACTS.iter().all(|field| field.missing));
    assert!(Job::HEADS.iter().all(|head| !head.destructive));
}

/// A job every template asks something of.
fn job(state: &str) -> Input<Job> {
    let mut input = Input::new();
    input.field("kind", Scalar::Text("torrent".into()));
    input.field("state", Scalar::Text(state.into()));
    input.field("private", Scalar::Bool(true));
    input.field("age_hours", Scalar::Uint(73));
    input.field("progress_percent", Scalar::Uint(99));
    input.fact("ratio", Observation::Known(Scalar::Float(2.0)));
    input.fact("seeding_goal_met", Observation::Known(Scalar::Bool(true)));
    input.fact("idle_hours", Observation::Known(Scalar::Uint(336)));
    input.fact("peers_leeching", Observation::Known(Scalar::Uint(0)));
    input
}

#[test]
fn every_template_is_a_sound_rule() {
    let expected = [
        (
            "tag-private",
            "queued",
            JobDecision {
                add_tags: vec!["private".into()],
                ..JobDecision::default()
            },
        ),
        (
            "limit-upload-after-ratio",
            "queued",
            JobDecision {
                upload_limit: NonZeroU64::new(102_400).map(RateLimit::BytesPerSecond),
                ..JobDecision::default()
            },
        ),
        (
            "stop-idle-seeds",
            "seeding",
            JobDecision {
                stop_seeding: true,
                ..JobDecision::default()
            },
        ),
        (
            "pause-stalled",
            "stalled",
            JobDecision {
                hold: Some(Hold::Pause),
                ..JobDecision::default()
            },
        ),
    ];
    assert_eq!(templates().len(), expected.len());
    for (template, (id, state, decision)) in templates().iter().zip(expected) {
        assert_eq!(template.id, id);
        let model = (template.model)();
        assert_eq!(decided(judge(&model, &job(state))), decision, "{id}");
    }
    let stalled = (templates()[3].model)();
    assert!(matches!(judge(&stalled, &job("paused")), Outcome::NoMatch));
}
