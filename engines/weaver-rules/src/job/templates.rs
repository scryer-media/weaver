// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::JobHead;
use crate::builder::{Comparison, Condition, Join, Model, Output, Section};

/// A rule to start from.
#[derive(Debug, Clone, Copy)]
pub struct Template {
    pub id: &'static str,
    pub model: fn() -> Model<JobHead>,
}

/// The rules offered to start from.
pub fn templates() -> &'static [Template] {
    &[
        Template {
            id: "tag-private",
            model: tag_private,
        },
        Template {
            id: "limit-upload-after-ratio",
            model: limit_upload_after_ratio,
        },
        Template {
            id: "stop-idle-seeds",
            model: stop_idle_seeds,
        },
        Template {
            id: "pause-stalled",
            model: pause_stalled,
        },
        Template {
            id: "tag-failed-uploads",
            model: tag_failed_uploads,
        },
    ]
}

fn all(conditions: Vec<Condition>, output: Output<JobHead>) -> Model<JobHead> {
    Model {
        join: Join::All,
        conditions,
        outputs: vec![output],
    }
}

fn condition(section: Section, name: &str, comparison: Comparison, value: &str) -> Condition {
    Condition {
        section,
        name: name.to_owned(),
        comparison,
        value: value.to_owned(),
        values: Vec::new(),
    }
}

fn job(name: &str, comparison: Comparison, value: &str) -> Condition {
    condition(Section::Subject, name, comparison, value)
}

fn fact(name: &str, comparison: Comparison, value: &str) -> Condition {
    condition(Section::Facts, name, comparison, value)
}

fn output(head: JobHead, value: &str) -> Output<JobHead> {
    Output {
        head,
        value: value.to_owned(),
        values: Vec::new(),
    }
}

fn tag_private() -> Model<JobHead> {
    all(
        vec![job("private", Comparison::IsTrue, "")],
        Output {
            values: vec!["private".to_owned()],
            ..output(JobHead::AddTags, "")
        },
    )
}

fn limit_upload_after_ratio() -> Model<JobHead> {
    all(
        vec![
            job("kind", Comparison::Equals, "torrent"),
            fact("ratio", Comparison::GreaterOrEqual, "2"),
        ],
        output(JobHead::SetUploadLimit, "102400"),
    )
}

fn stop_idle_seeds() -> Model<JobHead> {
    all(
        vec![
            job("state", Comparison::Equals, "seeding"),
            fact("seeding_goal_met", Comparison::IsTrue, ""),
            fact("idle_hours", Comparison::GreaterOrEqual, "336"),
            fact("peers_leeching", Comparison::Equals, "0"),
        ],
        output(JobHead::StopSeeding, ""),
    )
}

fn pause_stalled() -> Model<JobHead> {
    all(
        vec![
            job("state", Comparison::Equals, "stalled"),
            job("age_hours", Comparison::GreaterThan, "72"),
            job("progress_percent", Comparison::LessThan, "100"),
        ],
        output(JobHead::Pause, ""),
    )
}

fn tag_failed_uploads() -> Model<JobHead> {
    all(
        vec![
            job("kind", Comparison::Equals, "usenet_upload"),
            job("state", Comparison::Equals, "failed"),
        ],
        Output {
            values: vec!["upload-failed".to_owned()],
            ..output(JobHead::AddTags, "")
        },
    )
}
