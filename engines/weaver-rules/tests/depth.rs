// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! No accepted source can use up the stack. Every shape runs on a thread
//! with exactly the stack the crate asks for.

mod thing;

use std::fmt::Write;
use std::thread;

use thing::{Thing, decided, judge_all, keep, places, source, thing as a_thing};
use weaver_rules::{DiagnosticCode, Engine, Failure, MIN_STACK_BYTES, Outcome};

fn on_least_stack(test: impl FnOnce() + Send + 'static) {
    thread::Builder::new()
        .stack_size(MIN_STACK_BYTES)
        .spawn(test)
        .unwrap()
        .join()
        .unwrap();
}

/// What a shape comes to when it is evaluated.
#[derive(Clone, Copy)]
enum Gives {
    Keep,
    /// Regorus has no minus for anything but a number.
    Failure,
}

struct Shape {
    name: &'static str,
    /// The deepest accepted.
    bound: usize,
    past: DiagnosticCode,
    gives: Gives,
    rego: fn(usize) -> String,
}

const fn shape(name: &'static str, bound: usize, rego: fn(usize) -> String) -> Shape {
    Shape {
        name,
        bound,
        past: DiagnosticCode::TooDeep,
        gives: Gives::Keep,
        rego,
    }
}

fn nested(open: &str, middle: &str, close: &str, depth: usize) -> String {
    format!("{}{middle}{}", open.repeat(depth), close.repeat(depth))
}

/// `depth` definitions after the first, each written from the one before.
fn chained(first: &str, depth: usize, next: fn(usize) -> String, keep: &str) -> String {
    let mut rego = format!("{first}\n");
    for index in 1..=depth {
        writeln!(rego, "{}", next(index)).unwrap();
    }
    write!(rego, "keep if {}", keep.replace('#', &depth.to_string())).unwrap();
    rego
}

const SHAPES: &[Shape] = &[
    Shape {
        // Regorus's own bound on parentheses is below this crate's.
        past: DiagnosticCode::Syntax,
        ..shape("parentheses", 31, |n| {
            format!("keep if {} == 1", nested("(", "1", ")", n))
        })
    },
    shape("arrays", 7, |n| {
        format!("keep if {{ {} != 1 }}", nested("[", "1", "]", n))
    }),
    shape("sets", 7, |n| {
        format!("keep if {{ {} != 1 }}", nested("{", "1", "}", n))
    }),
    shape("objects", 7, |n| {
        format!("keep if {{ {} != 1 }}", nested("{\"a\": ", "1", "}", n))
    }),
    shape("comprehensions", 7, |n| {
        format!("keep if {{ {} != 1 }}", nested("[x | x := ", "1", "]", n))
    }),
    shape("every", 7, |n| {
        format!(
            "keep if {{ {} }}",
            nested("every x in [1] { ", "x == 1", " }", n)
        )
    }),
    shape("calls", 38, |n| {
        format!("keep if {} == 1", nested("abs(", "1", ")", n))
    }),
    shape("indexes", 23, |n| {
        format!("a := [0]\nkeep if {} == 0", nested("a[", "0", "]", n))
    }),
    Shape {
        gives: Gives::Failure,
        ..shape("minus", 37, |n| {
            format!("x := 1\nkeep if {}x != 9", "- ".repeat(n))
        })
    },
    shape("operators", 117, |n| {
        format!("keep if 1{} > 0", " + 1".repeat(n))
    }),
    shape("unions", 116, |n| {
        format!("keep if {{ {{1}}{} != 0 }}", " | {1}".repeat(n))
    }),
    shape("references", 118, |n| {
        format!("o := {{}}\nkeep if not o{}", ".a".repeat(n))
    }),
    shape("loops", 39, |n| {
        let loops: String = (0..n).map(|i| format!("some x{i} in [1]\n")).collect();
        format!("keep if {{\n{loops}}}")
    }),
    shape("loops over an index", 36, |n| {
        format!("a := [1]\nkeep if {{\n{}}}", "a[_] == 1\n".repeat(n))
    }),
    shape("rules", 16, |n| {
        chained("r0 := 1", n, |i| format!("r{i} := r{}", i - 1), "r# == 1")
    }),
    shape("rules that build sets", 11, |n| {
        let next = |i| format!("r{i} contains x if some x in r{}", i - 1);
        chained("r0 contains 1", n, next, "1 in r#")
    }),
    shape("functions", 14, |n| {
        chained(
            "f0(x) := x",
            n,
            |i| format!("f{i}(x) := f{}(x)", i - 1),
            "f#(1) == 1",
        )
    }),
    shape("functions with loops", 6, |n| {
        let next = |i| format!("f{i}(x) := count([y | some y in [f{}(x)]])", i - 1);
        chained("f0(x) := x", n, next, "f#(1) == 1")
    }),
    shape("values", 6, |n| {
        let next = |i| match i {
            1 => "f1(x) := [x]".to_owned(),
            _ => format!("f{i}(x) := f{0}(f{0}(x))", i - 1),
        };
        chained("f0(x) := x", n, next, "f#(1) != f#(2)")
    }),
    shape("repetitions in a pattern", 38, |n| {
        format!("keep if regex.match(\"a{}\", \"a\")", "*".repeat(n))
    }),
    shape("groups in a pattern", 38, |n| {
        format!(
            "keep if regex.match(\"{}\", \"a\")",
            nested("(", "a", ")", n)
        )
    }),
];

#[test]
fn every_shape_runs_at_its_bound_and_is_refused_past_it() {
    on_least_stack(|| {
        for shape in SHAPES {
            let rego = (shape.rego)(shape.bound);
            let (engine, refused) = Engine::<Thing>::build(&[source(1, &rego)]);
            assert_eq!(refused, [], "{}", shape.name);
            let judged = judge_all(&engine, &a_thing());
            match shape.gives {
                Gives::Keep => assert_eq!(decided(&judged[0].outcome), &keep(), "{}", shape.name),
                Gives::Failure => assert!(
                    matches!(judged[0].outcome, Outcome::Failed(Failure::Runtime)),
                    "{}",
                    shape.name
                ),
            }
            let past = places(&(shape.rego)(shape.bound + 1));
            assert_eq!(past[0].0, shape.past, "{}", shape.name);
        }
    });
}

#[test]
fn a_source_far_past_every_bound_is_refused() {
    on_least_stack(|| {
        for open in [
            "(", "[", "{", "{\"a\":", "[1 | ", "- ", "a[", "abs(", "1+", "not ", "[abs(",
        ] {
            let rego = format!("keep if {}", open.repeat(1980 / open.len()));
            assert_eq!(places(&rego)[0].0, DiagnosticCode::TooDeep, "{open}");
        }
    });
}

#[test]
fn what_does_not_nest_is_not_deep() {
    on_least_stack(|| {
        for rego in [
            format!("keep if {{\n{}}}", "input.thing.size > 1\n".repeat(150)),
            format!("keep if {{\n{}}}", "not input.thing.size < 1\n".repeat(150)),
            format!(
                "keep if false{}",
                "\nkeep if input.thing.size > 1".repeat(150)
            ),
            format!("keep if count([1{}]) > 1", ", -1".repeat(300)),
            format!("keep if \"{0}\" != `{0}` # {0}", "[(".repeat(300)).replace("!= `", "!= `x"),
        ] {
            let (engine, refused) = Engine::<Thing>::build(&[source(1, &rego)]);
            assert_eq!(refused, [], "{rego}");
            assert_eq!(decided(&judge_all(&engine, &a_thing())[0].outcome), &keep());
        }
    });
}

#[test]
fn a_cycle_is_refused() {
    on_least_stack(|| {
        for rego in [
            "f(x) := f(x)\nkeep if f(1)",
            "f(x) := y if { y := g(x) }\ng(x) := [f(x)]\nkeep if f(1)",
            "keep if a\na if b\nb if a",
            "keep if not data.weaver.thing.rule_7.keep",
            "p.a := 1\np.b := p\nkeep if p.a",
            "p.a := p[\"b\"]\np[x] := p.a if some x in [\"b\"]\nkeep if p.a",
            "import data.weaver.thing.rule_7.f as g\nf(x) := g(x)\nkeep if f(1)",
            "f(x) := y if { y := abs(x) with abs as f }\nkeep if f(1)",
        ] {
            let codes: Vec<_> = places(rego).into_iter().map(|place| place.0).collect();
            assert_eq!(codes, [DiagnosticCode::TooDeep], "{rego}");
        }
    });
}

#[test]
fn a_long_chain_of_replacements_behind_helpers_runs() {
    on_least_stack(|| {
        let mut plain = "lower(text)".to_owned();
        for letter in 'a'..='z' {
            plain = format!("replace({plain}, \"{letter}{letter}\", \"{letter}\")");
        }
        let rego = format!(
            "plain(text) := {plain}\nshort(text) := trim_space(plain(text))\n\
             same(a, b) if short(a) == short(b)\n\
             keep if same(input.thing.name, \" LLaammp\")"
        );
        let (engine, refused) = Engine::<Thing>::build(&[source(1, &rego)]);
        assert_eq!(refused, []);
        assert_eq!(decided(&judge_all(&engine, &a_thing())[0].outcome), &keep());
    });
}
