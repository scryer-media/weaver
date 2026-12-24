// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Rules about jobs and jobs to judge, to measure with.

use std::time::Duration;

use weaver_rules::job::{Job, JobFact, JobField};
use weaver_rules::{Input, Name, Observation, Revision, RuleId, RuleSource, Scalar};

/// Facts the large rule reads, each at least `KNOWN`.
const COUNTS: [JobFact; 12] = [
    JobFact::UploadedBytes,
    JobFact::DownloadedBytes,
    JobFact::HaveBytes,
    JobFact::WantedBytes,
    JobFact::Peers,
    JobFact::PeersSeeding,
    JobFact::SwarmSeeds,
    JobFact::SwarmLeechers,
    JobFact::ActiveHours,
    JobFact::SeedingHours,
    JobFact::CompletedHours,
    JobFact::DiskFreeBytes,
];
const KNOWN: u64 = 1000;
const CONDITIONS: usize = 48;

pub fn small(rule: usize) -> String {
    format!("add_tags := [\"r{rule}\"] if input.job.size_bytes % 100 == {rule}")
}

/// Holds for every subject, so all of it runs.
pub fn large() -> String {
    let mut rego = "add_tags := [\"large\"] if {\n".to_owned();
    for (at, fact) in COUNTS.iter().cycle().take(CONDITIONS).enumerate() {
        rego.push_str(&format!("  input.facts.{} > {at}\n", fact.name()));
    }
    for pattern in [
        r"^[Ss]ome[ ._-][Nn]ame",
        r"[._-](19|20)[0-9]{2}[._-]",
        r"(1080|2160)[pP]",
        r"[._-][xXhH]26[45]-",
        r"-[A-Za-z0-9]+$",
        r"^[^/]+$",
    ] {
        rego.push_str(&format!("  regex.match(`{pattern}`, input.job.name)\n"));
    }
    rego.push_str("  some tag in input.job.tags\n  startswith(tag, \"c\")\n}\n");
    rego.push_str("set_upload_limit := 1024 if input.facts.ratio > 1.5\n");
    rego
}

pub fn subject(at: u64) -> Input<Job> {
    let mut input = Input::new();
    input.field(
        JobField::Name,
        Scalar::Text(format!("Some.Name.2024.{at}.1080p.x265-GROUP").into()),
    );
    input.field(JobField::SizeBytes, Scalar::Uint(at));
    input.field(
        JobField::Tags,
        Scalar::TextList(["a".into(), "b".into(), "c".into()].into()),
    );
    input.fact(JobFact::Ratio, Observation::Known(Scalar::Float(2.0)));
    for fact in COUNTS {
        input.fact(fact, Observation::Known(Scalar::Uint(KNOWN + at)));
    }
    input
}

pub fn median(mut times: Vec<Duration>) -> Duration {
    times.sort_unstable();
    times[times.len() / 2]
}

/// The rules under the ids 1, 2 and so on.
pub fn sources(rules: &[String]) -> Vec<RuleSource<'_>> {
    (1..)
        .zip(rules)
        .map(|(id, rego)| RuleSource {
            id: RuleId(id),
            revision: Revision(1),
            rego,
        })
        .collect()
}
