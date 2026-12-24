// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! What comes of rules on a subject.

mod thing;

use std::cell::Cell;
use std::thread;
use std::time::Duration;

use thing::{
    Decision, FAILS_UNDER_WITH, INPUT_BYTES, LABEL_LEN, LABELS, MAX_LIMIT, NOTE_LEN, Reason, SHAPE,
    Seen, Thing, ThingFact, ThingField, ThingHead, decided, engine, judge, judge_all, judge_on,
    keep, mixed_rules, mixed_subjects, seen, sized, source, thing as a_thing,
};
use weaver_rules::{
    DiagnosticCode, Engine, Failure, Family, Input, Limits, Observation, Outcome,
    OutputProblemKind, RuleId, Scalar,
};

#[test]
fn a_rule_that_matches_decides_and_one_that_does_not_is_no_match() {
    assert_eq!(
        decided(&judge(SHAPE)),
        &Decision {
            labels: vec!["kept".to_owned()],
            ..keep()
        }
    );
    let mut other = a_thing();
    other.field(ThingField::Name, Scalar::Text("chair".into()));
    assert!(matches!(judge_on(SHAPE, &other), Outcome::NoMatch));
}

#[test]
fn every_output_reaches_the_family() {
    let rego = "keep := true\nlimit := input.thing.size + 2\nnote := upper(input.thing.name)\n\
                labels contains l if some l in [\"b\", \"a\", \"b\"]";
    assert_eq!(
        decided(&judge(rego)),
        &Decision {
            keep: true,
            limit: Some(42),
            note: Some("LAMP".to_owned()),
            labels: vec!["a".to_owned(), "b".to_owned()],
        }
    );
    assert_eq!(
        decided(&judge("labels := [\"b\", \"a\"]")).labels,
        ["b", "a"]
    );
}

#[test]
fn a_rule_is_held_while_a_fact_it_reads_is_unknown() {
    let mut input = a_thing();
    input.fact(ThingFact::Free, Observation::Unknown(Reason::NotYet));
    input.fact(ThingFact::Ratio, Observation::Unknown(Reason::Unsupported));
    // Were it run, this would fail.
    let fails = "keep if { to := 1 / 0; to > input.facts.free }";
    assert!(matches!(judge(fails), Outcome::Failed(Failure::Runtime)));
    let Outcome::Held(facts) = judge_on(fails, &input) else {
        panic!("not held");
    };
    assert_eq!(facts, [(ThingFact::Free, Reason::NotYet)]);
    let Outcome::Held(facts) = judge_on("keep if input.facts.free > input.facts.ratio", &input)
    else {
        panic!("not held");
    };
    // In the order of the catalog.
    assert_eq!(
        facts,
        [
            (ThingFact::Ratio, Reason::Unsupported),
            (ThingFact::Free, Reason::NotYet)
        ]
    );
    // One that reads neither runs.
    assert_eq!(
        decided(&judge_on("keep if input.facts.done", &input)),
        &keep()
    );
}

#[test]
fn a_rule_runs_when_a_fact_it_reads_is_absent() {
    let mut input = a_thing();
    input.fact(ThingFact::Free, Observation::Absent);
    assert_eq!(
        decided(&judge_on("keep if not input.facts.free", &input)),
        &keep()
    );
    assert!(matches!(
        judge_on("keep if input.facts.free > 0", &input),
        Outcome::NoMatch
    ));
    assert_eq!(
        decided(&judge_on(
            "limit := object.get(input.facts, \"free\", 5)",
            &input
        ))
        .limit,
        Some(5)
    );
}

#[test]
fn a_refused_rule_leaves_the_others() {
    let rules = [
        source(1, "keep := true"),
        source(2, "keep if input.thing.shape"),
        source(3, "limit := 3"),
    ];
    let (engine, refused) = Engine::<Thing>::build(&rules);
    assert_eq!(
        refused.iter().map(|rule| rule.id).collect::<Vec<_>>(),
        [RuleId(2)]
    );
    let held: Vec<_> = engine.rules().iter().map(|rule| rule.id).collect();
    assert_eq!(held, [RuleId(1), RuleId(3)]);
    let judged = judge_all(&engine, &a_thing());
    assert_eq!(decided(&judged[0].outcome), &keep());
    assert_eq!(decided(&judged[1].outcome).limit, Some(3));
}

#[test]
fn a_second_rule_under_one_id_is_refused() {
    let (engine, refused) =
        Engine::<Thing>::build(&[source(1, "keep := true"), source(1, "limit := 1")]);
    assert_eq!((engine.rules().len(), refused.len()), (1, 1));
    let codes: Vec<_> = refused[0]
        .diagnostics
        .iter()
        .map(|found| found.code())
        .collect();
    assert_eq!(codes, [DiagnosticCode::DuplicateRule]);
    assert_eq!(decided(&judge_all(&engine, &a_thing())[0].outcome), &keep());
}

#[test]
fn a_rule_that_fails_on_one_subject_fails_only_there() {
    let engine = engine(&[
        "keep := true",
        "limit := 80 / input.thing.size",
        "note := \"n\"",
    ]);
    let mut evaluator = engine.evaluator();
    let mut empty = a_thing();
    empty.field(ThingField::Size, Scalar::Uint(0));
    let mut out = Vec::new();
    evaluator.judge(&empty, |_| true, &mut out);
    evaluator.judge(&a_thing(), |_| true, &mut out);
    assert_eq!(out.len(), 6);
    assert!(matches!(out[1].outcome, Outcome::Failed(Failure::Runtime)));
    assert_eq!(decided(&out[4].outcome).limit, Some(2));
    for index in [0, 2, 3, 5] {
        decided(&out[index].outcome);
    }
}

#[test]
fn a_rule_out_of_time_says_so() {
    let limits = Limits {
        eval_time: Duration::from_nanos(1),
        timer_check_interval: 1.try_into().unwrap(),
        ..Thing::limits()
    };
    let counts =
        "keep if count([1 | some a in xs; some b in xs; some c in xs; a + b + c == 99]) == 0";
    let xs = "xs := [1, 2, 3, 4, 5, 6, 7, 8, 9]";
    let plain = format!("{xs}\n{counts}");
    let inside = format!(
        "{xs}\nf(x) := y if {{ y := count([1 | some a in xs; some b in xs; a + b == x]) }}\nkeep if f(99) == 0"
    );
    for rego in [&plain, &inside] {
        assert_eq!(decided(&judge(rego)), &keep());
        let (engine, refused) = Engine::<Thing>::build_with_limits(&[source(1, rego)], limits);
        assert_eq!(refused, []);
        let judged = judge_all(&engine, &a_thing());
        assert!(
            matches!(judged[0].outcome, Outcome::Failed(Failure::TimeLimit)),
            "{rego}"
        );
    }
}

#[test]
fn an_output_the_catalog_does_not_allow_never_decides() {
    use OutputProblemKind::*;
    let long = |length: usize| "é".repeat(length / 2);
    let cases = [
        ("keep := 1".to_owned(), ThingHead::Keep, WrongKind),
        ("keep := null".to_owned(), ThingHead::Keep, WrongKind),
        ("limit := \"1\"".to_owned(), ThingHead::Limit, WrongKind),
        ("note := 1".to_owned(), ThingHead::Note, WrongKind),
        ("labels := \"a\"".to_owned(), ThingHead::Labels, WrongKind),
        ("labels := [1]".to_owned(), ThingHead::Labels, WrongKind),
        ("limit := -1".to_owned(), ThingHead::Limit, Negative),
        ("limit := 0 - 0.5".to_owned(), ThingHead::Limit, Negative),
        ("limit := 1.5".to_owned(), ThingHead::Limit, NotWhole),
        (
            format!("limit := {}", MAX_LIMIT + 1),
            ThingHead::Limit,
            TooLarge,
        ),
        (
            "limit := 18446744073709551616".to_owned(),
            ThingHead::Limit,
            TooLarge,
        ),
        (
            format!("note := \"{}\"", long(NOTE_LEN + 2)),
            ThingHead::Note,
            TooLong,
        ),
        (
            format!("labels := [\"{}\"]", long(LABEL_LEN + 2)),
            ThingHead::Labels,
            TooLong,
        ),
        (
            format!("labels := [\"a\"{}]", ", \"a\"".repeat(LABELS)),
            ThingHead::Labels,
            TooMany,
        ),
        ("note := \"refused\"".to_owned(), ThingHead::Note, Refused),
        (
            "keep := true\nlimit := -1".to_owned(),
            ThingHead::Limit,
            Negative,
        ),
    ];
    for (rego, head, kind) in cases {
        let Outcome::Failed(Failure::Output(problem)) = judge(&rego) else {
            panic!("{rego}");
        };
        assert_eq!((problem.head, problem.kind), (head, kind), "{rego}");
    }
    let most = format!(
        "limit := {MAX_LIMIT}\nnote := \"{}\"\nlabels := [\"{}\"{}]",
        long(NOTE_LEN),
        long(LABEL_LEN),
        ", \"a\"".repeat(LABELS - 1)
    );
    assert_eq!(decided(&judge(&most)).limit, Some(MAX_LIMIT));
}

#[test]
fn an_input_over_its_limit_is_not_evaluated() {
    let sized = |size: usize| {
        let mut input = Input::new();
        input.field(ThingField::Name, Scalar::Text("x".repeat(size).into()));
        assert_eq!(input.size(), size);
        input
    };
    let engine = engine(&["keep := true", "limit := 1 / 0"]);
    for judged in judge_all(&engine, &sized(INPUT_BYTES + 1)) {
        assert!(matches!(
            judged.outcome,
            Outcome::Failed(Failure::InputTooLarge { size, limit })
                if size == INPUT_BYTES + 1 && limit == INPUT_BYTES
        ));
    }
    let judged = judge_all(&engine, &sized(INPUT_BYTES));
    assert_eq!(decided(&judged[0].outcome), &keep());
    assert!(matches!(
        judged[1].outcome,
        Outcome::Failed(Failure::Runtime)
    ));
}

#[test]
fn only_wanted_rules_run() {
    let engine = engine(&["limit := 1 / 0", "keep := true", "limit := 1 / 0"]);
    let asked = Cell::new(0);
    let mut out = Vec::new();
    engine.evaluator().judge(
        &a_thing(),
        |id| {
            asked.set(asked.get() + 1);
            id == RuleId(2)
        },
        &mut out,
    );
    assert_eq!(asked.get(), 3);
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].rule, RuleId(2));
    assert_eq!(decided(&out[0].outcome), &keep());
}

#[test]
fn a_clone_judges_the_same_on_another_thread() {
    let engine = engine(&[SHAPE, "limit := input.thing.size"]);
    let threads = [engine.clone(), engine].map(|engine| {
        thread::spawn(move || {
            judge_all(&engine, &a_thing())
                .iter()
                .map(|judged| decided(&judged.outcome).clone())
                .collect::<Vec<_>>()
        })
    });
    let [one, other] = threads.map(|thread| thread.join().unwrap());
    assert_eq!(one, other);
    assert_eq!(one[1].limit, Some(40));
}

#[test]
fn a_rule_that_fails_under_with_leaves_the_rules_after_it_alone() {
    let after = "limit := count(input.thing.labels)\nnote := input.thing.name";
    for fails in FAILS_UNDER_WITH {
        let judged = seen(judge_all(&engine(&[fails, after]), &sized(0)));
        assert_eq!(judged[0].1, Seen::Failed(Failure::Runtime), "{fails}");
        let alone = Decision {
            limit: Some(2),
            note: Some("lamp".to_owned()),
            ..Decision::default()
        };
        assert_eq!(judged[1].1, Seen::Decided(alone), "{fails}");
    }
}

#[test]
fn a_rule_that_fails_under_with_judges_the_next_subject_normally() {
    for fails in FAILS_UNDER_WITH {
        let engine = engine(&[fails]);
        let mut evaluator = engine.evaluator();
        let mut out = Vec::new();
        evaluator.judge(&sized(0), |_| true, &mut out);
        assert_eq!(
            seen(std::mem::take(&mut out))[0].1,
            Seen::Failed(Failure::Runtime),
            "{fails}"
        );
        evaluator.judge(&sized(40), |_| true, &mut out);
        assert_eq!(seen(out), seen(judge_all(&engine, &sized(40))), "{fails}");
    }
}

#[test]
fn rules_together_come_to_what_each_comes_to_alone() {
    let (rules, subjects) = (mixed_rules(), mixed_subjects());
    let sources: Vec<_> = (1..)
        .zip(&rules)
        .map(|(id, rego)| source(id, rego))
        .collect();
    let (together, refused) = Engine::<Thing>::build(&sources);
    assert_eq!(refused, []);
    let mut evaluator = together.evaluator();
    let mut kinds = [false; 4];
    for subject in &subjects {
        let mut judged = Vec::new();
        evaluator.judge(subject, |_| true, &mut judged);
        let judged = seen(judged);
        let alone: Vec<_> = sources
            .iter()
            .flat_map(|rule| {
                let (engine, refused) = Engine::<Thing>::build(&[*rule]);
                assert_eq!(refused, []);
                seen(judge_all(&engine, subject))
            })
            .collect();
        assert_eq!(judged, alone);
        for (_, outcome) in judged {
            kinds[match outcome {
                Seen::NoMatch => 0,
                Seen::Decided(_) => 1,
                Seen::Held(_) => 2,
                Seen::Failed(_) => 3,
            }] = true;
        }
    }
    assert_eq!(kinds, [true; 4]);
}

#[test]
fn a_rule_out_of_time_takes_none_from_the_others() {
    // No time at all, but nobody looks at the clock until a rule has done
    // more work than any of the small ones does, though not more than all.
    let limits = Limits {
        eval_time: Duration::from_nanos(1),
        timer_check_interval: 400.try_into().unwrap(),
        ..Thing::limits()
    };
    let long = "xs := [1, 2, 3, 4, 5, 6, 7, 8, 9]\n\
                keep if {\n  input.thing.size == 40\n  \
                count([1 | some a in xs; some b in xs; some c in xs; a + b + c == 99]) == 0\n}";
    let small = "limit := input.thing.size + count([1 | some l in input.thing.labels; l != \"\"])";
    let rules: Vec<_> = (1..=60)
        .map(|id| source(id, if id == 3 { long } else { small }))
        .collect();
    let (engine, refused) = Engine::<Thing>::build_with_limits(&rules, limits);
    assert_eq!(refused, []);
    let mut evaluator = engine.evaluator();
    for (size, of_long) in [
        (40, Seen::Failed(Failure::TimeLimit)),
        (41, Seen::NoMatch),
        (40, Seen::Failed(Failure::TimeLimit)),
    ] {
        let mut out = Vec::new();
        evaluator.judge(&sized(size), |_| true, &mut out);
        let judged = seen(out);
        assert_eq!(judged.len(), rules.len());
        for (rule, outcome) in judged {
            if rule == RuleId(3) {
                assert_eq!(outcome, of_long);
            } else {
                let limit = Decision {
                    limit: Some(size + 2),
                    ..Decision::default()
                };
                assert_eq!(outcome, Seen::Decided(limit), "{rule:?}");
            }
        }
    }
}

#[test]
fn an_evaluator_answers_for_the_subject_it_is_given() {
    let engine = engine(&[
        "limit := input.thing.size",
        "big if input.thing.size > 50\nkeep if big",
        "note := input.thing.name",
    ]);
    let mut other = sized(60);
    other.field(ThingField::Name, Scalar::Text("chair".into()));
    let mut evaluator = engine.evaluator();
    let mut out = Vec::new();
    evaluator.judge(&a_thing(), |_| true, &mut out);
    evaluator.judge(&other, |_| true, &mut out);
    let limit = |limit| {
        Seen::Decided(Decision {
            limit: Some(limit),
            ..Decision::default()
        })
    };
    let note = |note: &str| {
        Seen::Decided(Decision {
            note: Some(note.to_owned()),
            ..Decision::default()
        })
    };
    let outcomes: Vec<_> = seen(out).into_iter().map(|(_, outcome)| outcome).collect();
    assert_eq!(
        outcomes,
        [
            limit(40),
            Seen::NoMatch,
            note("lamp"),
            limit(60),
            Seen::Decided(keep()),
            note("chair"),
        ]
    );
}
