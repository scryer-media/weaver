// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Rules about jobs and jobs to judge, to measure with.

use std::time::Duration;

use weaver_rules::job::Job;
use weaver_rules::{Input, Observation, Revision, RuleId, RuleSource, Scalar};

/// Facts the large rule reads, each at least `KNOWN`.
const COUNTS: [&str; 12] = [
    "uploaded_bytes",
    "downloaded_bytes",
    "have_bytes",
    "wanted_bytes",
    "peers",
    "peers_seeding",
    "swarm_seeds",
    "swarm_leechers",
    "active_hours",
    "seeding_hours",
    "completed_hours",
    "disk_free_bytes",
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
        rego.push_str(&format!("  input.facts.{fact} > {at}\n"));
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
        "name",
        Scalar::Text(format!("Some.Name.2024.{at}.1080p.x265-GROUP").into()),
    );
    input.field("size_bytes", Scalar::Uint(at));
    input.field(
        "tags",
        Scalar::TextList(["a".into(), "b".into(), "c".into()].into()),
    );
    input.fact("ratio", Observation::Known(Scalar::Float(2.0)));
    for name in COUNTS {
        input.fact(name, Observation::Known(Scalar::Uint(KNOWN + at)));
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
