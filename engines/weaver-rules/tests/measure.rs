// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Prints how long rules about jobs take. Run by name, in a release build.

mod load;

use std::time::Instant;

use load::{large, median, small, sources, subject};
use weaver_rules::job::Job;
use weaver_rules::{Engine, Failure, Family, Outcome};

fn measure(name: &str, rules: &[String], subjects: u64) {
    let sources = sources(rules);
    // Every pattern is compiled anew for each build.
    let build = || {
        regorus::cache::clear();
        let start = Instant::now();
        let (engine, refused) = Engine::<Job>::build_with_limits(&sources, Job::limits());
        assert_eq!(refused, []);
        (engine, start.elapsed())
    };
    let (mut builds, mut firsts) = (Vec::new(), Vec::new());
    for _ in 0..5 {
        let (engine, took) = build();
        builds.push(took);
        let (input, mut out) = (subject(0), Vec::new());
        let start = Instant::now();
        engine.evaluator().judge(&input, |_| true, &mut out);
        firsts.push(start.elapsed());
    }
    let (built, first) = (median(builds), median(firsts));
    let (engine, _) = build();
    let mut evaluator = engine.evaluator();
    let (mut out, mut times) = (Vec::new(), Vec::new());
    let (mut decided, mut late, mut failed) = (0, 0, 0);
    let warm = subjects / 10;
    for at in 0..warm + subjects {
        let input = subject(at);
        out.clear();
        let start = Instant::now();
        evaluator.judge(&input, |_| true, &mut out);
        let took = start.elapsed();
        if at >= warm {
            times.push(took);
        }
        for judged in &out {
            match judged.outcome {
                Outcome::Decided(_) => decided += 1,
                Outcome::Failed(Failure::TimeLimit) => late += 1,
                Outcome::Failed(_) => failed += 1,
                Outcome::NoMatch | Outcome::Held(_) => {}
            }
        }
    }
    let per_subject = median(times).as_secs_f64() * 1e6;
    println!(
        "{name}: {:.2} us a rule, {per_subject:.1} us a subject, \
         the first {first:?}, built in {built:?} \
         ({decided} decided, {late} out of time, {failed} failed)",
        per_subject / rules.len() as f64
    );
}

#[test]
#[ignore = "prints how long rules take, run by name"]
fn rules_take_this_long() {
    let small = |count| (0..count).map(small).collect::<Vec<_>>();
    measure("5 small rules", &small(5), 5000);
    measure("50 small rules", &small(50), 2000);
    measure("1 large rule", &[large()], 5000);
    let mut one_fails = small(50);
    one_fails[25] = "set_upload_limit := 1 / (input.job.size_bytes - input.job.size_bytes)".into();
    measure("50 small rules, 1 fails", &one_fails, 2000);
}

#[test]
#[ignore = "prints how long 500 rules take, run by name"]
fn five_hundred_rules_take_this_long() {
    let rules: Vec<_> = (0..500).map(small).collect();
    measure("500 small rules", &rules, 200);
}
