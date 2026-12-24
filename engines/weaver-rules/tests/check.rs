// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! What a rule may say, and what the engine learns of it before it runs.

mod thing;

use std::collections::BTreeSet;

use thing::{ID, Thing, assert_refused, places, refusals, thing as a_thing};
use weaver_rules::{DiagnosticCode, Engine, Name, RuleId, check};

#[track_caller]
fn assert_reads(rego: &str, fields: &[&str], facts: &[&str]) {
    let reads = check::<Thing>(ID, rego).expect(rego).reads;
    assert_eq!(
        BTreeSet::from_iter(reads.fields.into_iter().map(Name::name)),
        BTreeSet::from_iter(fields.iter().copied()),
        "{rego}"
    );
    assert_eq!(
        BTreeSet::from_iter(reads.facts.into_iter().map(Name::name)),
        BTreeSet::from_iter(facts.iter().copied()),
        "{rego}"
    );
}

#[test]
fn every_code_reads_back() {
    let codes: BTreeSet<_> = DiagnosticCode::ALL
        .iter()
        .map(|code| code.as_str())
        .collect();
    assert_eq!(codes.len(), DiagnosticCode::ALL.len());
    for code in DiagnosticCode::ALL {
        assert_eq!(DiagnosticCode::parse(code.as_str()), Some(code));
    }
    assert_eq!(DiagnosticCode::parse("RULE_OTHER"), None);
}

#[test]
fn every_refusal_names_its_place() {
    use DiagnosticCode::*;
    for (rego, code, line, column) in [
        ("keep if (1", Syntax, 1, 11),
        ("keep if {\n  1 == 1\n  ) }", Syntax, 3, 3),
        ("keep if input.thing.name == \"lamp", Syntax, 1, 29),
        (
            "import input.thing\nkeep if thing.size > 1",
            InputImport,
            1,
            8,
        ),
        ("import input.facts as f\nkeep if f.done", InputImport, 1, 8),
        ("keep if count(input) > 0", WholeInput, 1, 15),
        ("keep if input[input.thing.name]", WholeInput, 1, 9),
        ("keep if input.thing == {}", WholeSubject, 1, 9),
        ("keep if count(input.facts) > 0", WholeFacts, 1, 15),
        (
            "n := \"name\"\nkeep if input.thing[n] == \"a\"",
            DynamicField,
            2,
            9,
        ),
        ("keep if input.thing[_] == \"a\"", DynamicField, 1, 9),
        ("n := \"done\"\nkeep if input.facts[n]", DynamicFact, 2, 9),
        ("keep if input.other.name", UnknownSection, 1, 9),
        ("keep if input.thing.shape == \"a\"", UnknownField, 1, 9),
        ("keep if input.facts.age > 1", UnknownFact, 1, 9),
        ("keep if data.weaver.thing.rule_1.keep", OutsideData, 1, 9),
        ("keep if a\na if keep", TooDeep, 1, 1),
        (
            "p := \"a\"\nkeep if regex.match(p, \"a\")",
            DynamicPattern,
            2,
            9,
        ),
        (
            "keep if numbers.range(1, 2)[0] == 1",
            UnsupportedBuiltin,
            1,
            9,
        ),
    ] {
        assert_refused(rego, code, line, column);
    }
}

#[test]
fn a_place_is_counted_in_the_stored_source() {
    use DiagnosticCode::*;
    let rule = "keep if input.facts.age > 1";
    // Neither line, one, the other, and both; the added ones never count.
    assert_refused(rule, UnknownFact, 1, 9);
    assert_refused(&format!("import rego.v1\n{rule}"), UnknownFact, 2, 9);
    assert_refused(&format!("package mine\n{rule}"), UnknownFact, 2, 9);
    assert_refused(
        &format!("package mine\nimport rego.v1\n\n{rule}"),
        UnknownFact,
        4,
        9,
    );
    // The package a rule names is replaced, whatever its length.
    assert_refused(
        &format!("package a.very.long[\"näme\"]; {rule}").replace("; ", "\n"),
        UnknownFact,
        2,
        9,
    );
    // A column counts characters.
    assert_refused("keep if \"ünï\" == input.facts.age", UnknownFact, 1, 18);
    assert_refused("package a\nkeep if ) # x", Syntax, 2, 9);
}

#[test]
fn a_source_over_a_limit_is_refused() {
    use DiagnosticCode::TooLarge;
    let long = format!("keep if true # {}", "x\n# ".repeat(4000));
    assert_eq!(places(&long), [(TooLarge, None, None)]);
    assert_refused(&"\n".repeat(201).replace('\n', "#\n"), TooLarge, 201, 1);
    let wide = |characters: usize| format!("keep if true\n#{}", "é".repeat(characters - 1));
    assert_refused(&wide(2001), TooLarge, 2, 2001);
    assert!(check::<Thing>(ID, &wide(2000)).is_ok());
}

#[test]
fn every_problem_of_a_rule_is_listed_in_order() {
    use DiagnosticCode::*;
    let rego = "keep if {\n  input.facts.age > 1\n  input.thing.shape == input.other.x\n}";
    assert_eq!(
        places(rego),
        [
            (UnknownFact, Some(2), Some(3)),
            (UnknownField, Some(3), Some(3)),
            (UnknownSection, Some(3), Some(24)),
        ]
    );
}

#[test]
fn what_analysis_finds_is_refused_as_syntax() {
    for rego in ["keep if x > 1", "keep if { x := 1; x := 2 }"] {
        for refusal in refusals(rego) {
            assert_eq!(refusal.code(), DiagnosticCode::Syntax, "{rego}");
        }
    }
}

#[test]
fn a_name_for_a_part_of_the_input_is_followed() {
    assert_reads("keep if { t := input.thing; t.size > 1 }", &["size"], &[]);
    assert_reads("keep if { f := input.facts; f.done }", &[], &["done"]);
    assert_reads(
        "keep if { i := input; f := i.facts; t := i[\"thing\"]; f.done; t[\"name\"] == \"a\" }",
        &["name"],
        &["done"],
    );
    assert_reads(
        "keep if object.get(input.facts, \"free\", 0) > 1",
        &[],
        &["free"],
    );
    assert_reads(
        "keep if object.get(input, [\"facts\", \"free\"], 0) > 1",
        &[],
        &["free"],
    );
    assert_reads(
        "keep if { f := object.get(input, \"facts\", {}); object.get(f, \"free\", input.thing.size) > 1 }",
        &["size"],
        &["free"],
    );
    assert_reads(
        "names := [n | t := input.thing; some n in t.labels]\nkeep if \"red\" in names",
        &["labels"],
        &[],
    );
}

#[test]
fn a_name_cannot_hide_what_is_read() {
    use DiagnosticCode::*;
    assert_refused(
        "n := \"done\"\nkeep if { f := input.facts; f[n] }",
        DynamicFact,
        2,
        29,
    );
    assert_refused(
        "keep if { f := input.facts; count(f) > 0 }",
        WholeFacts,
        1,
        35,
    );
    assert_refused(
        "n := \"a\"\nkeep if object.get(input.facts, n, 0) > 1",
        DynamicFact,
        2,
        9,
    );
    assert_refused("g(x) := x.done\nkeep if g(input.facts)", WholeFacts, 2, 11);
    assert_refused(
        "keep if { f := input.facts; [1 | f == {}] != [] }",
        WholeFacts,
        1,
        34,
    );
    // An inner name of the same spelling is another value.
    assert_reads(
        "keep if { f := input.facts; f.done; every f in [1] { f == 1 } }",
        &[],
        &["done"],
    );
    // Another function may see what `object.get` was given.
    assert_refused(
        "g(o, k, d) := o.done\nkeep if object.get(input.facts, \"free\", 0) with object.get as g",
        WholeFacts,
        2,
        20,
    );
}

#[test]
fn reads_are_gathered_across_helpers() {
    assert_reads(
        "big if input.thing.size > limit_for(input.thing.name)\n\
         limit_for(name) := 10 if name == \"lamp\"\n\
         limit_for(name) := 20 if name != \"lamp\"\n\
         spare := input.facts.free\n\
         keep if { big; spare > 1 }",
        &["name", "size"],
        &["free"],
    );
}

#[test]
fn a_rule_reads_only_its_own_data() {
    use DiagnosticCode::OutsideData;
    let own = "data.weaver.thing.rule_7";
    for (path, column) in [
        ("data.weaver.thing.rule_1.keep", 9),
        ("data.weaver.thing.wrap.rule_1.decision", 9),
        ("data.weaver.thing.wrap.rule_7.decision", 9),
        ("data == {}", 9),
        ("data.weaver == {}", 9),
        ("data.weaver.thing == {}", 9),
        ("data.weaver.thing.rule_7 == {}", 9),
        ("data.other.x", 9),
        ("data.weaver.other.rule_7.x", 9),
        ("data[input.thing.name].x", 9),
        ("data.weaver.thing[input.thing.name].x", 9),
        ("data.weaver.thing.rule_7[input.thing.name]", 9),
        ("object.get(data.weaver.thing, \"rule_1\", 0) == 1", 9),
        ("[1 | data.weaver.thing.rule_1.keep] != []", 14),
    ] {
        assert_refused(&format!("keep if {path}"), OutsideData, 1, column);
    }
    assert_eq!(
        places("import data.weaver.thing as t\nkeep if t.rule_1.keep"),
        [
            (OutsideData, Some(1), Some(8)),
            (OutsideData, Some(2), Some(9))
        ]
    );
    assert_refused("keep if { d := data.weaver; true }", OutsideData, 1, 16);

    assert_reads(
        &format!("big if input.thing.size > 1\nkeep if {own}.big"),
        &["size"],
        &[],
    );
    let rego = format!(
        "import {own}.twice as t\ntwice(x) := x * 2\nkeep if {{ t(2) == 4; {own}.twice(1) == 2 }}"
    );
    let (engine, refused) = Engine::<Thing>::build(&[thing::source(7, &rego)]);
    assert_eq!(refused, []);
    let judged = thing::judge_all(&engine, &a_thing());
    assert_eq!(thing::decided(&judged[0].outcome), &thing::keep());
}

#[test]
fn a_rule_that_reads_another_never_gets_past_its_unknown_facts() {
    let (engine, refused) = Engine::<Thing>::build(&[
        thing::source(1, "keep if data.weaver.thing.rule_2.spare"),
        thing::source(2, "spare if input.facts.free > 1"),
    ]);
    assert_eq!(engine.rules().len(), 1);
    assert_eq!(engine.rules()[0].id, RuleId(2));
    assert_eq!(refused.len(), 1);
    assert_eq!(refused[0].id, RuleId(1));
    assert_eq!(
        refused[0].diagnostics[0].code(),
        DiagnosticCode::OutsideData
    );
}

#[test]
fn a_builtin_off_the_list_is_refused_however_it_is_named() {
    use DiagnosticCode::*;
    for (rego, line, column) in [
        ("keep if time.now_ns() > 0", 1, 9),
        ("keep if {\n  1 in numbers.range(1, 3)\n}", 2, 8),
        ("keep if sprintf(\"%d\", [1]) == \"1\"", 1, 9),
        ("keep if { print(1) }", 1, 11),
        ("keep if missing(1)", 1, 9),
        ("keep if { f := numbers.range; f(1, 2) != [] }", 1, 31),
        ("keep if abs(1) == 1 with abs as rand.intn", 1, 33),
        (
            "f(x, y) := x\nkeep if f(1, 2) != [] with f as numbers.range",
            2,
            33,
        ),
    ] {
        assert!(
            places(rego).contains(&(UnsupportedBuiltin, Some(line), Some(column))),
            "{rego}: {:?}",
            places(rego)
        );
    }
    assert_refused(
        "keep if startswith(\"a\", \"a\") with startswith as regex.match",
        DynamicPattern,
        1,
        49,
    );
}

#[test]
fn a_rule_may_have_its_own_function_under_a_builtin_name() {
    let own = "numbers.range(a, b) := [b, a]\nkeep if numbers.range(1, 2) == [2, 1]";
    assert_eq!(thing::decided(&thing::judge(own)), &thing::keep());
}

#[test]
fn a_regular_expression_must_be_a_literal() {
    assert!(check::<Thing>(ID, "keep if regex.match(`^l.*p$`, input.thing.name)").is_ok());
    for pattern in ["input.thing.name", "concat(\"\", [\"a\"])", "lower(\"A\")"] {
        assert_refused(
            &format!("keep if regex.match({pattern}, \"a\")"),
            DiagnosticCode::DynamicPattern,
            1,
            9,
        );
    }
}

#[test]
fn a_hash_belongs_to_the_stored_source() {
    let hash = |id, rego| check::<Thing>(RuleId(id), rego).unwrap().hash;
    assert_eq!(hash(1, "keep if true"), hash(2, "keep if true"));
    assert_ne!(hash(1, "keep if true"), hash(1, "keep if true "));
}
