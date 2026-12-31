// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::time::Instant;

use weaver_rules::Scalar;
use weaver_server_rules_store::{JobId, LoadedSource, Revision, RuleId, RuleMode};

use super::{Bench, limits, size};
use crate::facts::JobFacts;
use crate::judge::{JUDGE_CHUNK, Judge};
use crate::pass::PASS_JOBS;

const JOBS: u64 = 10_000;
const RULES: u32 = 5;

fn rego(rule: u32) -> String {
    format!("add_tags := [\"r{rule}\"] if input.job.size_bytes % 100 == {rule}")
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "prints how long a pass over 10,000 jobs takes, run by name"]
async fn a_pass_over_ten_thousand_jobs() {
    let bench = Bench::new().await;
    for rule in 0..RULES {
        bench.add(&format!("r{rule}"), &rego(rule)).await;
    }
    bench.settle().await;
    for pass in 0..5 {
        for job in 0..JOBS {
            bench.jobs().put(job, &[size(job + pass * JOBS)]);
        }
        bench.take_judged();
        let start = Instant::now();
        bench.jobs().ring();
        bench.settle().await;
        println!("chunk {JUDGE_CHUNK}, pass {pass}: {:?}", start.elapsed());
        assert_eq!(bench.take_judged().len() as u64, JOBS * u64::from(RULES));
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "prints how long one request keeps the thread, run by name"]
async fn a_request_of_each_size() {
    let judge = Judge::start(limits()).unwrap();
    let sources = (0..RULES)
        .map(|rule| LoadedSource {
            rule_id: RuleId(rule + 1),
            revision: Revision(1),
            mode: RuleMode::DryRun,
            position: rule,
            rego: rego(rule),
        })
        .collect();
    let (engine, refused) = judge.build(sources).await.unwrap();
    assert_eq!(refused.len(), 0);
    let wanted: Vec<_> = (1..=RULES).map(weaver_rules::RuleId).collect();
    let ids: Vec<u64> = (0..JOBS).collect();
    for chunk in [1, 16, 64, PASS_JOBS] {
        let mut times = Vec::new();
        for ids in ids.chunks(chunk) {
            let jobs = ids
                .iter()
                .map(|id| {
                    let mut facts = JobFacts::new(JobId(*id));
                    facts.field(weaver_rules::job::JobField::SizeBytes, Scalar::Uint(*id));
                    (facts.to_input(), wanted.clone())
                })
                .collect();
            let start = Instant::now();
            let judged = judge.judge(&engine, 1, jobs).await.unwrap();
            times.push(start.elapsed());
            assert_eq!(judged.len(), ids.len());
        }
        times.sort_unstable();
        println!(
            "{chunk} jobs: median {:?}, longest {:?}, all {:?}",
            times[times.len() / 2],
            times[times.len() - 1],
            times.iter().sum::<std::time::Duration>(),
        );
    }
}
