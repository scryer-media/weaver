// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::{Job, JobFact, JobField, JobHead, JobKind, JobState};
use crate::builder::{Comparison, Condition, Entry, Join, Model, Output};

/// Which rule to start from it is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum TemplateId {
    TagPrivate,
    LimitUploadAfterRatio,
    StopIdleSeeds,
    PauseStalled,
    TagFailedUploads,
}

/// A rule to start from.
#[derive(Debug, Clone, Copy)]
pub struct Template {
    pub id: TemplateId,
    pub model: fn() -> Model<Job>,
}

/// The rules offered to start from.
pub fn templates() -> &'static [Template] {
    &[
        Template {
            id: TemplateId::TagPrivate,
            model: tag_private,
        },
        Template {
            id: TemplateId::LimitUploadAfterRatio,
            model: limit_upload_after_ratio,
        },
        Template {
            id: TemplateId::StopIdleSeeds,
            model: stop_idle_seeds,
        },
        Template {
            id: TemplateId::PauseStalled,
            model: pause_stalled,
        },
        Template {
            id: TemplateId::TagFailedUploads,
            model: tag_failed_uploads,
        },
    ]
}

fn all(conditions: Vec<Condition<Job>>, output: Output<JobHead>) -> Model<Job> {
    Model {
        join: Join::All,
        conditions,
        outputs: vec![output],
    }
}

fn condition(entry: Entry<Job>, comparison: Comparison, value: &str) -> Condition<Job> {
    Condition {
        entry,
        comparison,
        value: value.to_owned(),
        values: Vec::new(),
    }
}

fn job(field: JobField, comparison: Comparison, value: &str) -> Condition<Job> {
    condition(Entry::Field(field), comparison, value)
}

fn fact(fact: JobFact, comparison: Comparison, value: &str) -> Condition<Job> {
    condition(Entry::Fact(fact), comparison, value)
}

fn output(head: JobHead, value: &str) -> Output<JobHead> {
    Output {
        head,
        value: value.to_owned(),
        values: Vec::new(),
    }
}

fn tag_private() -> Model<Job> {
    all(
        vec![job(JobField::Private, Comparison::IsTrue, "")],
        Output {
            values: vec!["private".to_owned()],
            ..output(JobHead::AddTags, "")
        },
    )
}

fn limit_upload_after_ratio() -> Model<Job> {
    all(
        vec![
            job(
                JobField::Kind,
                Comparison::Equals,
                JobKind::Torrent.as_str(),
            ),
            fact(JobFact::Ratio, Comparison::GreaterOrEqual, "2"),
        ],
        output(JobHead::SetUploadLimit, "102400"),
    )
}

fn stop_idle_seeds() -> Model<Job> {
    all(
        vec![
            job(
                JobField::State,
                Comparison::Equals,
                JobState::Seeding.as_str(),
            ),
            fact(JobFact::SeedingGoalMet, Comparison::IsTrue, ""),
            fact(JobFact::IdleHours, Comparison::GreaterOrEqual, "336"),
            fact(JobFact::PeersLeeching, Comparison::Equals, "0"),
        ],
        output(JobHead::StopSeeding, ""),
    )
}

fn pause_stalled() -> Model<Job> {
    all(
        vec![
            job(
                JobField::State,
                Comparison::Equals,
                JobState::Stalled.as_str(),
            ),
            job(JobField::AgeHours, Comparison::GreaterThan, "72"),
            job(JobField::ProgressPercent, Comparison::LessThan, "100"),
        ],
        output(JobHead::Pause, ""),
    )
}

fn tag_failed_uploads() -> Model<Job> {
    all(
        vec![
            job(
                JobField::Kind,
                Comparison::Equals,
                JobKind::UsenetUpload.as_str(),
            ),
            job(
                JobField::State,
                Comparison::Equals,
                JobState::Failed.as_str(),
            ),
        ],
        Output {
            values: vec!["upload-failed".to_owned()],
            ..output(JobHead::AddTags, "")
        },
    )
}
