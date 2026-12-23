// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! What comes of rules on a subject.

mod thing;

use std::cell::Cell;
use std::thread;
use std::time::Duration;

use thing::{
    Decision, INPUT_BYTES, LABEL_LEN, LABELS, MAX_LIMIT, NOTE_LEN, Reason, Thing, decided, engine,
    judge, judge_all, judge_on, keep, source, thing as a_thing,
};
use weaver_rules::{
    DiagnosticCode, Engine, Failure, Family, Input, Limits, Observation, Outcome,
    OutputProblemKind, RuleId, Scalar,
};

const SHAPE: &str = r#"package weaver.job.rule_7
import rego.v1

keep if {
    input.facts.done
    input.facts.free > 0
    input.thing.name == "lamp"
}

labels := ["kept"] if keep
"#;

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
    other.field("name", Scalar::Text("chair".into()));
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
    input.fact("free", Observation::Unknown(Reason::NotYet));
    input.fact("ratio", Observation::Unknown(Reason::Unsupported));
    // Were it run, this would fail.
    let fails = "keep if { to := 1 / 0; to > input.facts.free }";
    assert!(matches!(judge(fails), Outcome::Failed(Failure::Runtime)));
    let Outcome::Held(facts) = judge_on(fails, &input) else {
        panic!("not held");
    };
    assert_eq!(facts, [("free", Reason::NotYet)]);
    let Outcome::Held(facts) = judge_on("keep if input.facts.free > input.facts.ratio", &input)
    else {
        panic!("not held");
    };
    assert_eq!(
        facts,
        [("free", Reason::NotYet), ("ratio", Reason::Unsupported)]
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
    input.fact("free", Observation::Absent);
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
        .map(|found| found.code)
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
    empty.field("size", Scalar::Uint(0));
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
        ("keep := 1".to_owned(), "keep", WrongKind),
        ("keep := null".to_owned(), "keep", WrongKind),
        ("limit := \"1\"".to_owned(), "limit", WrongKind),
        ("note := 1".to_owned(), "note", WrongKind),
        ("labels := \"a\"".to_owned(), "labels", WrongKind),
        ("labels := [1]".to_owned(), "labels", WrongKind),
        ("limit := -1".to_owned(), "limit", Negative),
        ("limit := 0 - 0.5".to_owned(), "limit", Negative),
        ("limit := 1.5".to_owned(), "limit", NotWhole),
        (format!("limit := {}", MAX_LIMIT + 1), "limit", TooLarge),
        (
            "limit := 18446744073709551616".to_owned(),
            "limit",
            TooLarge,
        ),
        (
            format!("note := \"{}\"", long(NOTE_LEN + 2)),
            "note",
            TooLong,
        ),
        (
            format!("labels := [\"{}\"]", long(LABEL_LEN + 2)),
            "labels",
            TooLong,
        ),
        (
            format!("labels := [\"a\"{}]", ", \"a\"".repeat(LABELS)),
            "labels",
            TooMany,
        ),
        ("note := \"refused\"".to_owned(), "note", Refused),
        ("keep := true\nlimit := -1".to_owned(), "limit", Negative),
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
        input.field("name", Scalar::Text("x".repeat(size).into()));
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
