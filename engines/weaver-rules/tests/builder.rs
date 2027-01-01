// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! What a form may ask, the rule it becomes, and how it is stored.

use std::collections::BTreeSet;

use weaver_rules::builder::{
    Coded, Comparison, DecodeError, EncodeError, Entry, Join, MAX_CONDITIONS, MAX_MODEL_BYTES,
    MAX_OPERAND_BYTES, MAX_SET_ITEMS, Model, OperandKind, Problem, Problems, RowProblem, Section,
    comparisons, decode, encode, schema, write,
};
use weaver_rules::job::{Job, JobFact, JobField, JobHead, Unmeasured};
use weaver_rules::{
    Family, FieldSpec, HeadKind, Input, Name, Observation, Outcome, Scalar, ScalarKind, check,
};

mod form;
mod thing;

use form::{ID, all, among, condition, decided, judge, list, output, sound};
use thing::{Decision, Reason, Thing, ThingFact, ThingField, ThingHead};

/// The operand of each case, and values on both sides of it.
struct Case {
    value: &'static str,
    values: Vec<&'static str>,
    inputs: Vec<Scalar>,
}

fn text(text: &str) -> Scalar {
    Scalar::Text(text.into())
}

fn texts(items: &[&str]) -> Scalar {
    Scalar::TextList(items.iter().map(|item| (*item).into()).collect())
}

fn case<N: Name>(field: &FieldSpec<N>) -> Case {
    let case = |value, values: &[&'static str], inputs| Case {
        value,
        values: values.to_vec(),
        inputs,
    };
    match field.kind {
        ScalarKind::Bool => case("", &[], vec![Scalar::Bool(true), Scalar::Bool(false)]),
        ScalarKind::Int => case("-5", &[], [-6, -5, 7].map(Scalar::Int).to_vec()),
        // Past what a float can tell apart.
        ScalarKind::Uint => case(
            "9007199254740993",
            &[],
            [
                9_007_199_254_740_992,
                9_007_199_254_740_993,
                9_007_199_254_740_994,
            ]
            .map(Scalar::Uint)
            .to_vec(),
        ),
        ScalarKind::Float => case(
            "0.250000",
            &[],
            [-0.5, 0.25, 0.3].map(Scalar::Float).to_vec(),
        ),
        ScalarKind::Text if !field.choices.is_empty() => case(
            field.choices[0],
            &field.choices[..1],
            field.choices.iter().map(|choice| text(choice)).collect(),
        ),
        ScalarKind::Text => case(
            "am",
            &["am", "sofa"],
            ["am", "lamp", "sofa", ""].map(text).to_vec(),
        ),
        ScalarKind::TextList if !field.choices.is_empty() => case(
            field.choices[0],
            &field.choices[..1],
            vec![
                texts(&field.choices[..2]),
                texts(&field.choices[1..]),
                texts(&[]),
            ],
        ),
        ScalarKind::TextList => case(
            "red",
            &["red", "blue"],
            vec![texts(&["old", "red"]), texts(&["old"]), texts(&[])],
        ),
    }
}

/// Whether a comparison holds, worked out without a rule.
fn holds(comparison: Comparison, case: &Case, value: Option<&Scalar>) -> bool {
    let Some(value) = value else {
        return comparison == Comparison::HasNoValue;
    };
    let order = || match value {
        Scalar::Int(value) => value.cmp(&case.value.parse().unwrap()),
        Scalar::Uint(value) => value.cmp(&case.value.parse().unwrap()),
        Scalar::Float(value) => value.total_cmp(&case.value.parse().unwrap()),
        Scalar::Text(value) => (**value).cmp(case.value),
        Scalar::Bool(_) | Scalar::TextList(_) => panic!("{value:?} has no order"),
    };
    let one_of = || matches!(value, Scalar::Text(value) if case.values.contains(&&**value));
    let contains = || match value {
        Scalar::Text(value) => value.contains(case.value),
        Scalar::TextList(items) => items.iter().any(|item| **item == *case.value),
        _ => panic!("{value:?} contains nothing"),
    };
    let items = || match value {
        Scalar::TextList(items) => items,
        _ => panic!("{value:?} is no list"),
    };
    let any = || items().iter().any(|item| case.values.contains(&&**item));
    match comparison {
        Comparison::IsTrue => *value == Scalar::Bool(true),
        Comparison::IsFalse => *value == Scalar::Bool(false),
        Comparison::Equals => order().is_eq(),
        Comparison::NotEquals => order().is_ne(),
        Comparison::GreaterThan => order().is_gt(),
        Comparison::GreaterOrEqual => order().is_ge(),
        Comparison::LessThan => order().is_lt(),
        Comparison::LessOrEqual => order().is_le(),
        Comparison::IsOneOf => one_of(),
        Comparison::IsNotOneOf => !one_of(),
        Comparison::Contains => contains(),
        Comparison::NotContains => !contains(),
        Comparison::ContainsAny => any(),
        Comparison::ContainsNone => !any(),
        Comparison::IsEmpty => items().is_empty(),
        Comparison::IsNotEmpty => !items().is_empty(),
        Comparison::HasValue => true,
        Comparison::HasNoValue => false,
    }
}

fn matched<F: Family>(outcome: Outcome<F>) -> bool {
    match outcome {
        Outcome::Decided(_) => true,
        Outcome::NoMatch => false,
        Outcome::Held(facts) => panic!("held for {facts:?}"),
        Outcome::Failed(failure) => panic!("failed: {failure:?}"),
    }
}

/// Every comparison of every field and fact, on values that satisfy it, that
/// do not, and that are not there.
fn every_comparison<F: Family>(flag: F::Head, unknown: F::Reason) {
    for spec in F::FIELDS {
        every_comparison_of(Entry::<F>::Field(spec.field), spec, flag, unknown);
    }
    for spec in F::FACTS {
        every_comparison_of(Entry::<F>::Fact(spec.field), spec, flag, unknown);
    }
}

fn every_comparison_of<F: Family, N: Name>(
    entry: Entry<F>,
    spec: &FieldSpec<N>,
    flag: F::Head,
    unknown: F::Reason,
) {
    let case = case(spec);
    for &(comparison, _) in comparisons(spec) {
        let model = all(
            vec![weaver_rules::builder::Condition {
                value: case.value.to_owned(),
                ..among(entry, comparison, &case.values)
            }],
            vec![output(flag, "")],
        );
        let about = format!("{} {}", spec.field.name(), comparison.as_str());

        let checked = check::<F>(ID, &sound::<F>(&model)).expect(&about);
        let (fields, facts) = match entry {
            Entry::Field(field) => (BTreeSet::from([field]), BTreeSet::new()),
            Entry::Fact(fact) => (BTreeSet::new(), BTreeSet::from([fact])),
        };
        assert_eq!((checked.reads.fields, checked.reads.facts), (fields, facts));

        let on = |value: Option<&Scalar>| {
            let mut input = Input::<F>::new();
            match (entry, value) {
                (Entry::Field(field), Some(value)) => input.field(field, value.clone()),
                (Entry::Field(_), None) => panic!("{about} is always there"),
                (Entry::Fact(fact), Some(value)) => {
                    input.fact(fact, Observation::Known(value.clone()));
                }
                (Entry::Fact(fact), None) => input.fact(fact, Observation::Absent),
            }
            matched(judge(&model, &input))
        };
        let mut seen = BTreeSet::new();
        let missing = spec.missing.then_some(None);
        for value in case.inputs.iter().map(Some).chain(missing) {
            let expected = holds(comparison, &case, value);
            assert_eq!(on(value), expected, "{about} on {value:?}");
            seen.insert(expected);
        }
        assert_eq!(seen.len(), 2, "{about} was not seen both ways");

        if let (true, Entry::Fact(fact)) = (spec.missing, entry) {
            let mut input = Input::<F>::new();
            input.fact(fact, Observation::Unknown(unknown));
            let outcome = judge(&model, &input);
            assert!(matches!(outcome, Outcome::Held(_)), "{about}");
        }
    }
}

#[test]
fn every_comparison_of_a_thing_means_what_it_says() {
    every_comparison::<Thing>(ThingHead::Keep, Reason::NotYet);
}

#[test]
fn every_comparison_of_a_job_means_what_it_says() {
    every_comparison::<Job>(JobHead::Pause, Unmeasured::NotRead);
}

#[test]
fn a_form_joins_its_conditions() {
    let conditions = vec![
        condition(
            Entry::Field(ThingField::Size),
            Comparison::GreaterThan,
            "10",
        ),
        condition(Entry::Field(ThingField::Name), Comparison::Equals, "lamp"),
        condition(Entry::Fact(ThingFact::Done), Comparison::IsTrue, ""),
    ];
    for held in 0..8 {
        let on = |bit: u32| held >> bit & 1 == 1;
        let mut input = Input::<Thing>::new();
        input.field(ThingField::Size, Scalar::Uint(if on(0) { 11 } else { 10 }));
        input.field(ThingField::Name, text(if on(1) { "lamp" } else { "sofa" }));
        input.fact(ThingFact::Done, Observation::Known(Scalar::Bool(on(2))));
        for (join, expected) in [(Join::All, held == 7), (Join::Any, held != 0)] {
            let model = Model {
                join,
                ..all(conditions.clone(), vec![output(ThingHead::Keep, "")])
            };
            assert_eq!(matched(judge(&model, &input)), expected, "{join:?} {held}");
        }
    }
}

#[test]
fn a_form_sets_every_type_of_output() {
    let model = all(
        vec![condition(
            Entry::Field(ThingField::Size),
            Comparison::Equals,
            "40",
        )],
        vec![
            output(ThingHead::Keep, ""),
            output(ThingHead::Limit, "0250"),
            output(ThingHead::Note, "a note"),
            list(ThingHead::Labels, &["red", "old"]),
        ],
    );
    let decision = decided(judge(&model, &thing::thing()));
    let expected = Decision {
        keep: true,
        limit: Some(250),
        note: Some("a note".to_owned()),
        labels: vec!["red".to_owned(), "old".to_owned()],
    };
    assert_eq!(decision, expected);
}

#[test]
fn a_form_is_written_the_same_each_time() {
    let model = Model {
        join: Join::Any,
        ..all(
            vec![
                condition(Entry::Fact(ThingFact::Free), Comparison::NotEquals, "007"),
                among(
                    Entry::Field(ThingField::Name),
                    Comparison::IsOneOf,
                    &["b", "a"],
                ),
            ],
            vec![output(ThingHead::Keep, ""), output(ThingHead::Limit, "5")],
        )
    };
    let rego = r#"package weaver.thing.rule_3

import rego.v1

matched if {
    object.get(input.facts, "free", null) != null
    input.facts.free != 7
}

matched if {
    input.thing.name in {"b", "a"}
}

keep := true if matched

limit := 5 if matched
"#;
    assert_eq!(write::<Thing>(ID, &model).unwrap(), rego);
}

#[test]
fn any_text_a_rule_can_hold_arrives_as_it_was_typed() {
    let typed = "a \"b\" \\ \\n ${c} `d` {e} é 漢 🦀";
    let model = all(
        vec![
            condition(Entry::Field(JobField::Name), Comparison::Equals, typed),
            condition(
                Entry::Field(JobField::Category),
                Comparison::Contains,
                typed,
            ),
            among(
                Entry::Fact(JobFact::TrackerHosts),
                Comparison::ContainsAny,
                &[typed],
            ),
        ],
        vec![
            output(JobHead::RunScript, typed),
            list(JobHead::AddTags, &[typed]),
        ],
    );
    let mut input = Input::<Job>::new();
    input.field(JobField::Name, text(typed));
    input.field(JobField::Category, text(&format!("<{typed}>")));
    input.fact(JobFact::TrackerHosts, Observation::Known(texts(&[typed])));
    let decision = decided(judge(&model, &input));
    assert_eq!(decision.run_script.as_deref(), Some(typed));
    assert_eq!(decision.add_tags, [typed.into()]);
}

fn problem_of(field: ThingField, value: &str) -> Option<Problem> {
    let model = all(
        vec![condition(Entry::Field(field), Comparison::Equals, value)],
        vec![output(ThingHead::Keep, "")],
    );
    let problems = write::<Thing>(ID, &model).err()?;
    assert_eq!((problems.outputs.len(), problems.whole), (0, None));
    assert_eq!(problems.conditions.len(), 1);
    Some(problems.conditions[0].problem)
}

#[test]
fn a_number_is_read_as_it_was_typed() {
    use Problem::*;
    let long = "0".repeat(MAX_OPERAND_BYTES + 1);
    for (field, typed, expected) in [
        (ThingField::Size, "", Some(Unfinished)),
        (ThingField::Size, " 1", Some(NotANumber)),
        (ThingField::Size, "1e3", Some(NotANumber)),
        (ThingField::Size, "+1", Some(NotANumber)),
        (ThingField::Size, "-", Some(NotANumber)),
        (ThingField::Size, ".5", Some(NotANumber)),
        (ThingField::Size, "5.", Some(NotANumber)),
        (ThingField::Size, "1.2.3", Some(NotANumber)),
        (ThingField::Size, "١", Some(NotANumber)),
        (ThingField::Size, "1.5", Some(NotWhole)),
        (ThingField::Size, "-1.5", Some(NotWhole)),
        (ThingField::Size, "-1", Some(Negative)),
        (ThingField::Size, "-0", None),
        (ThingField::Size, "1.0", None),
        (ThingField::Size, "18446744073709551615", None),
        (ThingField::Size, "18446744073709551616", Some(TooLarge)),
        (ThingField::Size, &long, Some(TooLong)),
        (ThingField::Shift, "-9223372036854775808", None),
        (ThingField::Shift, "-9223372036854775809", Some(TooLarge)),
        (ThingField::Shift, "9223372036854775807", None),
        (ThingField::Shift, "9223372036854775808", Some(TooLarge)),
        (ThingField::Shift, "0.5", Some(NotWhole)),
        (ThingField::Weight, "-0.123456", None),
        (ThingField::Weight, "0.1234567", Some(TooLong)),
        (ThingField::Weight, "18446744073709551616", Some(TooLarge)),
    ] {
        assert_eq!(problem_of(field, typed), expected, "{field:?} {typed}");
    }
}

#[test]
fn a_text_is_bounded_and_must_fit_a_rule() {
    use Problem::*;
    let longest = "x".repeat(MAX_OPERAND_BYTES);
    let long = "x".repeat(MAX_OPERAND_BYTES + 1);
    for (field, typed, expected) in [
        (ThingField::Name, "", None),
        (ThingField::Name, &longest, None),
        (ThingField::Name, &long, Some(TooLong)),
        (ThingField::Name, "a\nb", Some(Unrepresentable)),
        (ThingField::Name, "a\0b", Some(Unrepresentable)),
        (ThingField::Name, "a\u{85}b", Some(Unrepresentable)),
        (ThingField::Name, "a\u{2028}b", Some(Unrepresentable)),
        (ThingField::Name, "a\u{2029}b", Some(Unrepresentable)),
        (ThingField::Color, "", Some(Unfinished)),
        (ThingField::Color, "red", None),
        (ThingField::Color, "green", Some(NotAChoice)),
        // Offered, but not to be compared this way.
        (ThingField::Fragile, "true", Some(Unfinished)),
    ] {
        assert_eq!(problem_of(field, typed), expected, "{field:?} {typed:?}");
    }
}

#[test]
fn a_set_reports_its_first_problem() {
    use Problem::*;
    let long = "x".repeat(MAX_OPERAND_BYTES + 1);
    let most = vec!["x"; MAX_SET_ITEMS];
    let more = vec!["x"; MAX_SET_ITEMS + 1];
    for (values, expected) in [
        (vec![], Some(Empty)),
        (vec!["x", ""], Some(Empty)),
        (vec!["\n", "", &long], Some(TooLong)),
        (vec!["x", "\n"], Some(Unrepresentable)),
        (most, None),
        (more, Some(TooMany)),
    ] {
        let model = all(
            vec![among(
                Entry::Field(ThingField::Labels),
                Comparison::ContainsAny,
                &values,
            )],
            vec![output(ThingHead::Keep, "")],
        );
        let found = write::<Thing>(ID, &model).err();
        let found = found.map(|problems| problems.conditions[0].problem);
        assert_eq!(found, expected, "{values:?}");
    }
}

#[test]
fn an_item_of_a_list_must_be_a_choice() {
    use Problem::*;
    let statuses = schema::<Job>();
    let statuses = statuses
        .fields
        .iter()
        .find(|field| field.entry == Entry::Fact(JobFact::TrackerStatuses))
        .unwrap();
    for choice in statuses.choices {
        assert_eq!(status_problem(&[choice]), [None; 4], "{choice}");
    }
    assert_eq!(status_problem(&["Working"]), [Some(NotAChoice); 4]);
    assert_eq!(status_problem(&[""]), [Some(Unfinished); 4]);
}

/// What is wrong with a tracker status in each comparison that takes one.
fn status_problem(typed: &[&str]) -> [Option<Problem>; 4] {
    [
        Comparison::Contains,
        Comparison::NotContains,
        Comparison::ContainsAny,
        Comparison::ContainsNone,
    ]
    .map(|comparison| {
        let row = weaver_rules::builder::Condition {
            value: typed[0].to_owned(),
            ..among(Entry::Fact(JobFact::TrackerStatuses), comparison, typed)
        };
        let problems = write::<Job>(ID, &all(vec![row], vec![output(JobHead::Pause, "")])).err()?;
        Some(problems.conditions[0].problem)
    })
}

#[test]
fn an_output_keeps_to_its_bounds() {
    use Problem::*;
    for (row, expected) in [
        (output(ThingHead::Limit, ""), Unfinished),
        (output(ThingHead::Limit, "1001"), TooLarge),
        (output(ThingHead::Note, ""), Empty),
        (output(ThingHead::Note, "nine byte"), TooLong),
        (list(ThingHead::Labels, &[]), Empty),
        (list(ThingHead::Labels, &["a", "b", "c", "d"]), TooMany),
        (list(ThingHead::Labels, &["sevenby"]), TooLong),
    ] {
        let model = all(
            vec![condition(
                Entry::Fact(ThingFact::Done),
                Comparison::IsTrue,
                "",
            )],
            vec![output(ThingHead::Keep, ""), row],
        );
        let problems = write::<Thing>(ID, &model).unwrap_err();
        let expected = Problems {
            outputs: vec![RowProblem {
                row: 1,
                problem: expected,
            }],
            ..Problems::default()
        };
        assert_eq!(problems, expected, "{model:?}");
    }
}

#[test]
fn every_problem_of_a_form_is_reported() {
    let good = condition(Entry::Fact(ThingFact::Done), Comparison::IsTrue, "");
    let bad = condition(Entry::Field(ThingField::Size), Comparison::Equals, "x");
    let row = |row, problem| RowProblem { row, problem };

    let none = write::<Thing>(ID, &all(vec![], vec![])).unwrap_err();
    assert_eq!(none.whole, Some(Problem::Empty));

    let mut conditions = vec![good; MAX_CONDITIONS];
    conditions.push(bad);
    let model = all(
        conditions,
        vec![
            output(ThingHead::Keep, ""),
            output(ThingHead::Limit, "x"),
            output(ThingHead::Limit, "1"),
            output(ThingHead::Keep, ""),
        ],
    );
    let expected = Problems {
        conditions: vec![row(MAX_CONDITIONS, Problem::NotANumber)],
        outputs: vec![
            row(1, Problem::NotANumber),
            row(2, Problem::Duplicate),
            row(3, Problem::Duplicate),
        ],
        whole: Some(Problem::TooMany),
    };
    assert_eq!(write::<Thing>(ID, &model), Err(expected));
}

/// Forms that take the most of one bound each.
fn largest() -> [Model<Job>; 3] {
    let quotes = "\"".repeat(MAX_OPERAND_BYTES);
    let widest = vec![quotes.as_str(); MAX_SET_ITEMS];
    let short = "\"".repeat(120);
    let many = vec![short.as_str(); MAX_SET_ITEMS];
    let rows =
        |entry, comparison, values: &[&str], count| vec![among(entry, comparison, values); count];
    let outputs = vec![output(JobHead::Pause, "")];
    [
        all(
            rows(
                Entry::Field(JobField::Name),
                Comparison::IsNotOneOf,
                &widest,
                7,
            ),
            outputs.clone(),
        ),
        all(
            rows(
                Entry::Fact(JobFact::TrackerHosts),
                Comparison::ContainsNone,
                &many,
                MAX_CONDITIONS,
            ),
            outputs.clone(),
        ),
        Model {
            join: Join::Any,
            ..all(
                rows(
                    Entry::Fact(JobFact::TrackerHosts),
                    Comparison::ContainsNone,
                    &many,
                    MAX_CONDITIONS,
                ),
                outputs,
            )
        },
    ]
}

#[test]
fn the_largest_form_that_can_be_stored_is_a_sound_job_rule() {
    for model in largest() {
        let stored = encode(&model).unwrap();
        assert!(stored.len() > MAX_MODEL_BYTES * 7 / 8, "{}", stored.len());
        sound::<Job>(&model);
    }
}

fn full() -> Model<Thing> {
    let entries = [
        Entry::Field(ThingField::Name),
        Entry::Fact(ThingFact::Owner),
    ];
    Model {
        join: Join::Any,
        conditions: Comparison::ALL
            .iter()
            .zip(entries.into_iter().cycle())
            .map(|(comparison, entry)| weaver_rules::builder::Condition {
                value: "é \"1\"".to_owned(),
                ..among(entry, *comparison, &["", "漢", "x"])
            })
            .collect(),
        outputs: vec![
            output(ThingHead::Limit, "5"),
            list(ThingHead::Labels, &["red", ""]),
        ],
    }
}

#[test]
fn a_form_is_stored_and_read_back() {
    let empty: Model<Thing> = all(vec![], vec![]);
    assert_eq!(encode(&empty).unwrap(), [2, 1, 0, 0, 0, 0]);
    for model in [full(), empty] {
        assert_eq!(decode::<Thing>(&encode(&model).unwrap()), Ok(model));
    }
}

/// Every output of a family is stored by a code of its own and read back.
fn every_output_is_stored<F: Family>() {
    let codes: BTreeSet<_> = F::HEADS.iter().map(|spec| spec.head.code()).collect();
    assert_eq!(codes.len(), F::HEADS.len());
    for spec in F::HEADS {
        let head = spec.head;
        assert_eq!(F::Head::from_code(head.code()), Some(head));
        let model: Model<F> = all(vec![], vec![output(head, "")]);
        let stored = encode(&model).unwrap();
        assert_eq!(stored, [2, 1, 0, 0, 1, 0, head.code(), 0, 0, 0, 0]);
        assert_eq!(decode(&stored), Ok(model));
    }
    for code in (0..=u8::MAX).filter(|code| !codes.contains(code)) {
        assert_eq!(F::Head::from_code(code), None, "{code}");
    }
}

/// Every field or fact of a family has a code of its own and is read back.
fn every_name_is_read_back<N: Name>(catalog: &[FieldSpec<N>]) {
    let codes: BTreeSet<_> = catalog.iter().map(|spec| spec.field.code()).collect();
    assert_eq!(codes.len(), catalog.len());
    for spec in catalog {
        assert_eq!(N::from_code(spec.field.code()), Some(spec.field));
    }
    for code in (0..=u8::MAX).filter(|code| !codes.contains(code)) {
        assert_eq!(N::from_code(code), None, "{code}");
    }
}

#[test]
fn a_condition_is_stored_by_codes() {
    every_name_is_read_back(Thing::FIELDS);
    every_name_is_read_back(Thing::FACTS);
    every_name_is_read_back(Job::FIELDS);
    every_name_is_read_back(Job::FACTS);
    // What rules already stored say.
    assert_eq!(
        JobField::ALL.map(JobField::code),
        core::array::from_fn(|at| at as u8 + 1)
    );
    assert_eq!(
        JobFact::ALL.map(JobFact::code),
        core::array::from_fn(|at| at as u8 + 1)
    );

    for (entry, section, name) in [
        (Entry::Field(JobField::Private), 1, 6),
        (Entry::Fact(JobFact::ErrorCode), 2, 57),
    ] {
        let model: Model<Job> = all(vec![condition(entry, Comparison::IsTrue, "")], vec![]);
        let stored = encode(&model).unwrap();
        let comparison = Comparison::IsTrue as u8;
        assert_eq!(
            stored,
            [2, 1, 1, 0, section, name, comparison, 0, 0, 0, 0, 0, 0]
        );
        assert_eq!(decode(&stored), Ok(model));
    }
}

#[test]
fn an_output_is_stored_by_its_code() {
    every_output_is_stored::<Thing>();
    every_output_is_stored::<Job>();
    // What rules already stored say.
    assert_eq!(JobHead::ALL.map(JobHead::code), [1, 2, 3, 4, 5, 6, 7, 8, 9]);
}

#[test]
fn a_form_too_large_to_store_is_refused() {
    let form = |length| -> Model<Thing> {
        all(
            vec![],
            vec![
                output(ThingHead::Note, &"x".repeat(length)),
                output(ThingHead::Keep, ""),
            ],
        )
    };
    let rest = encode(&form(0)).unwrap().len();
    let most = encode(&form(MAX_MODEL_BYTES - rest)).unwrap();
    assert_eq!(most.len(), MAX_MODEL_BYTES);
    assert!(decode::<Thing>(&most).is_ok());
    let past = encode(&form(MAX_MODEL_BYTES - rest + 1));
    assert_eq!(past, Err(EncodeError::TooLarge));
    assert_eq!(
        decode::<Thing>(&vec![1; MAX_MODEL_BYTES + 1]),
        Err(DecodeError::TooLarge)
    );
}

#[test]
fn a_damaged_form_is_an_error() {
    let bytes = encode(&full()).unwrap();
    for end in 0..bytes.len() {
        assert_eq!(
            decode::<Thing>(&bytes[..end]),
            Err(DecodeError::Truncated),
            "{end}"
        );
    }
    // Any byte changed to anything gives a form or an error, never a panic.
    for at in 0..bytes.len() {
        for byte in 0..=u8::MAX {
            let mut damaged = bytes.clone();
            damaged[at] = byte;
            if let Ok(model) = decode::<Thing>(&damaged) {
                assert_eq!(encode(&model).unwrap(), damaged);
            }
        }
    }

    let unknown = |what| Err(DecodeError::UnknownCode { what });
    let row = |section, name, comparison| {
        [2, 1, 1, 0, section, name, comparison, 0, 0, 0, 0, 0, 0].to_vec()
    };
    for (bytes, expected) in [
        (vec![3, 1, 0, 0, 0, 0], Err(DecodeError::UnknownVersion)),
        // The first version, which kept an output by its name.
        (
            [&[1, 1, 0, 0, 1, 0, 4, 0], &b"keep"[..], &[0, 0, 0, 0]].concat(),
            Err(DecodeError::UnknownVersion),
        ),
        (vec![2, 3, 0, 0, 0, 0], unknown(Coded::Join)),
        (row(3, 1, 1), unknown(Coded::Section)),
        (row(1, 0, 1), unknown(Coded::Field)),
        (row(1, 8, 1), unknown(Coded::Field)),
        (row(2, 0, 1), unknown(Coded::Fact)),
        (row(2, 8, 1), unknown(Coded::Fact)),
        (row(1, 1, 19), unknown(Coded::Comparison)),
        (vec![2, 1, 0, 0, 0, 0, 0], Err(DecodeError::Trailing)),
        (vec![2, 1, 0, 0, 1, 0, 0, 0, 0, 0, 0], unknown(Coded::Head)),
        (vec![2, 1, 0, 0, 1, 0, 5, 0, 0, 0, 0], unknown(Coded::Head)),
        // More conditions than the bytes hold, then a longer text.
        (vec![2, 1, 255, 255, 0, 0], Err(DecodeError::Truncated)),
        (
            vec![2, 1, 0, 0, 1, 0, 1, 255, 255, 0, 0],
            Err(DecodeError::Truncated),
        ),
        (
            vec![2, 1, 0, 0, 1, 0, 1, 1, 0, 0xff, 0, 0],
            Err(DecodeError::NotText),
        ),
    ] {
        assert_eq!(decode::<Thing>(&bytes), expected, "{bytes:?}");
    }
}

#[test]
fn every_code_is_read_back_from_its_text() {
    fn all<T: Copy + PartialEq + core::fmt::Debug>(
        known: &[T],
        as_str: fn(T) -> &'static str,
        parse: fn(&str) -> Option<T>,
    ) {
        let texts: BTreeSet<_> = known.iter().map(|code| as_str(*code)).collect();
        assert_eq!(texts.len(), known.len());
        for code in known {
            assert_eq!(parse(as_str(*code)), Some(*code));
            // The text is the variant's own name.
            let name = as_str(*code).replace('_', "").to_lowercase();
            assert_eq!(name, format!("{code:?}").to_lowercase());
        }
        assert_eq!(parse(""), None);
    }
    all(Section::ALL, Section::as_str, Section::parse);
    all(Join::ALL, Join::as_str, Join::parse);
    all(Comparison::ALL, Comparison::as_str, Comparison::parse);
    all(OperandKind::ALL, OperandKind::as_str, OperandKind::parse);
    all(Problem::ALL, Problem::as_str, Problem::parse);
}

#[test]
fn the_schema_lists_the_whole_catalog() {
    let schema = schema::<Thing>();
    let entries: Vec<_> = schema.fields.iter().map(|field| field.entry).collect();
    let fields = Thing::FIELDS.iter().map(|spec| Entry::Field(spec.field));
    let facts = Thing::FACTS.iter().map(|spec| Entry::Fact(spec.field));
    assert_eq!(entries, fields.chain(facts).collect::<Vec<_>>());

    let color = &schema.fields[4];
    assert_eq!(color.choices, ["red", "blue"]);
    let offered = [
        (Comparison::Equals, OperandKind::Text),
        (Comparison::NotEquals, OperandKind::Text),
        (Comparison::IsOneOf, OperandKind::TextSet),
        (Comparison::IsNotOneOf, OperandKind::TextSet),
    ];
    assert_eq!(color.comparisons, offered);
    let done = schema
        .fields
        .iter()
        .find(|field| field.entry == Entry::Fact(ThingFact::Done));
    let offered = [
        Comparison::IsTrue,
        Comparison::IsFalse,
        Comparison::HasValue,
        Comparison::HasNoValue,
    ]
    .map(|comparison| (comparison, OperandKind::None));
    assert_eq!(done.unwrap().comparisons, offered);

    assert_eq!(schema.heads.len(), Thing::HEADS.len());
    assert_eq!(schema.heads[1].head, ThingHead::Limit);
    assert_eq!(schema.heads[1].kind, HeadKind::Uint { max: 1000 });
    assert!(!schema.heads[1].destructive);
    assert_eq!(schema.max_conditions, MAX_CONDITIONS);
    assert_eq!(schema.max_set_items, MAX_SET_ITEMS);
    assert_eq!(schema.max_operand_bytes, MAX_OPERAND_BYTES);
}
