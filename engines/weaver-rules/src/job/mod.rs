// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Rules about one job: a torrent, a Usenet download, or an upload of either
//! kind.

use core::num::NonZeroU64;
use core::time::Duration;
use std::sync::Arc;

use crate::builder::{FormOutput, Problem, RowProblem};
use crate::family::{Family, FieldSpec, HeadKind, HeadSpec};
use crate::limits::Limits;
use crate::output::{Heads, OutputProblem, OutputProblemKind};
use crate::value::{Scalar, ScalarKind};

mod names;
mod templates;

pub use names::{
    JobCrossSeedOrigin, JobCrossSeedSource, JobFact, JobField, JobHead, JobKind, JobPauser,
    JobSource, JobState, JobTorrentVersion, JobTrackerStatus,
};
pub use templates::{Template, TemplateId, templates};

/// Most tags one rule may add, and most it may remove.
pub const MAX_TAGS: usize = 16;
/// Bytes in a tag.
pub const MAX_TAG_BYTES: usize = 64;
/// The highest rate a rule may set, in bytes per second.
pub const MAX_RATE: u64 = 1 << 40;
/// Bytes in the name of a script.
pub const MAX_SCRIPT_BYTES: usize = 120;

/// The family of rules about jobs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Job;

/// Why a fact about a job is unknown.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Unmeasured {
    /// No tracker has answered yet.
    NoTrackerAnswer,
    /// Its source could not be read.
    NotRead,
}

impl Unmeasured {
    pub const ALL: [Self; 2] = [Self::NoTrackerAnswer, Self::NotRead];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::NoTrackerAnswer => "no_tracker_answer",
            Self::NotRead => "not_read",
        }
    }

    pub fn parse(code: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|known| known.as_str() == code)
    }
}

/// What a rule asks to be done with a job.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct JobDecision {
    pub add_tags: Vec<Arc<str>>,
    pub remove_tags: Vec<Arc<str>>,
    pub upload_limit: Option<RateLimit>,
    pub download_limit: Option<RateLimit>,
    pub hold: Option<Hold>,
    pub stop_seeding: bool,
    pub run_script: Option<Arc<str>>,
    /// Has the search sources searched for it before a sweep's others.
    pub search_cross_seeds: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RateLimit {
    /// Takes away the limit there is.
    None,
    BytesPerSecond(NonZeroU64),
}

impl RateLimit {
    fn new(rate: u64) -> Self {
        NonZeroU64::new(rate).map_or(Self::None, Self::BytesPerSecond)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Hold {
    Pause,
    Resume,
}

impl Hold {
    pub const ALL: [Self; 2] = [Self::Pause, Self::Resume];
}

const fn field<N: Copy>(field: N, kind: ScalarKind) -> FieldSpec<N> {
    FieldSpec {
        field,
        kind,
        choices: &[],
        missing: false,
    }
}

const fn fact(fact: JobFact, kind: ScalarKind) -> FieldSpec<JobFact> {
    FieldSpec {
        missing: true,
        ..field(fact, kind)
    }
}

const fn head(head: JobHead, kind: HeadKind) -> HeadSpec<JobHead> {
    HeadSpec {
        head,
        kind,
        destructive: false,
    }
}

const TAGS: HeadKind = HeadKind::TextList {
    max_items: MAX_TAGS,
    max_len: MAX_TAG_BYTES,
};
const RATE: HeadKind = HeadKind::Uint { max: MAX_RATE };

// Each enum lists its catalog in order, so a name's place in one is its place
// in the other.
const _: () = {
    assert!(Job::FIELDS.len() == JobField::ALL.len());
    let mut at = 0;
    while at < Job::FIELDS.len() {
        assert!(Job::FIELDS[at].field as usize == at);
        at += 1;
    }
    assert!(Job::FACTS.len() == JobFact::ALL.len());
    let mut at = 0;
    while at < Job::FACTS.len() {
        assert!(Job::FACTS[at].field as usize == at);
        at += 1;
    }
};

impl Family for Job {
    const NAME: &'static str = "job";
    const SUBJECT: &'static str = "job";
    type Field = JobField;
    const FIELDS: &'static [FieldSpec<JobField>] = &[
        FieldSpec {
            choices: JobKind::NAMES,
            ..field(JobField::Kind, ScalarKind::Text)
        },
        field(JobField::Name, ScalarKind::Text),
        // Empty when the job has none.
        field(JobField::Category, ScalarKind::Text),
        field(JobField::Tags, ScalarKind::TextList),
        FieldSpec {
            choices: JobState::NAMES,
            ..field(JobField::State, ScalarKind::Text)
        },
        field(JobField::Private, ScalarKind::Bool),
        field(JobField::SizeBytes, ScalarKind::Uint),
        field(JobField::ProgressPercent, ScalarKind::Uint),
        field(JobField::AgeHours, ScalarKind::Uint),
    ];
    type Fact = JobFact;
    const FACTS: &'static [FieldSpec<JobFact>] = &[
        // What was moved, and how fast.
        fact(JobFact::Ratio, ScalarKind::Float),
        fact(JobFact::UploadedBytes, ScalarKind::Uint),
        fact(JobFact::DownloadedBytes, ScalarKind::Uint),
        fact(JobFact::RunUploadedBytes, ScalarKind::Uint),
        fact(JobFact::RunDownloadedBytes, ScalarKind::Uint),
        fact(JobFact::WastedBytes, ScalarKind::Uint),
        fact(JobFact::HaveBytes, ScalarKind::Uint),
        fact(JobFact::WantedBytes, ScalarKind::Uint),
        fact(JobFact::RemainingBytes, ScalarKind::Uint),
        fact(JobFact::UploadBps, ScalarKind::Uint),
        fact(JobFact::DownloadBps, ScalarKind::Uint),
        fact(JobFact::UploadAvgBps, ScalarKind::Uint),
        fact(JobFact::DownloadAvgBps, ScalarKind::Uint),
        fact(JobFact::EtaSeconds, ScalarKind::Uint),
        fact(JobFact::UploadLimit, ScalarKind::Uint),
        fact(JobFact::DownloadLimit, ScalarKind::Uint),
        // Peers it is connected to, and the whole swarm.
        fact(JobFact::Peers, ScalarKind::Uint),
        fact(JobFact::PeersSeeding, ScalarKind::Uint),
        fact(JobFact::PeersLeeching, ScalarKind::Uint),
        fact(JobFact::MaxPeers, ScalarKind::Uint),
        fact(JobFact::SwarmSeeds, ScalarKind::Uint),
        fact(JobFact::SwarmLeechers, ScalarKind::Uint),
        // How long, or how long ago.
        fact(JobFact::ActiveHours, ScalarKind::Uint),
        fact(JobFact::SeedingHours, ScalarKind::Uint),
        fact(JobFact::ConsecutiveSeedingHours, ScalarKind::Uint),
        fact(JobFact::IdleHours, ScalarKind::Uint),
        fact(JobFact::CompletedHours, ScalarKind::Uint),
        fact(JobFact::LastSeenCompleteHours, ScalarKind::Uint),
        // Of a torrent alone.
        fact(JobFact::SeedingGoalMet, ScalarKind::Bool),
        fact(JobFact::Forced, ScalarKind::Bool),
        fact(JobFact::CrossSeed, ScalarKind::Bool),
        FieldSpec {
            choices: JobSource::NAMES,
            ..fact(JobFact::Source, ScalarKind::Text)
        },
        FieldSpec {
            choices: JobTorrentVersion::NAMES,
            ..fact(JobFact::Version, ScalarKind::Text)
        },
        fact(JobFact::Infohash, ScalarKind::Text),
        fact(JobFact::OriginalName, ScalarKind::Text),
        fact(JobFact::Comment, ScalarKind::Text),
        fact(JobFact::CreatedBy, ScalarKind::Text),
        fact(JobFact::TrackerHosts, ScalarKind::TextList),
        FieldSpec {
            choices: JobTrackerStatus::NAMES,
            ..fact(JobFact::TrackerStatuses, ScalarKind::TextList)
        },
        fact(JobFact::TrackerRule, ScalarKind::Text),
        fact(JobFact::QueuePosition, ScalarKind::Uint),
        // What holds it, and where it is.
        FieldSpec {
            choices: JobPauser::NAMES,
            ..fact(JobFact::PausedBy, ScalarKind::Text)
        },
        fact(JobFact::StorageDir, ScalarKind::Text),
        fact(JobFact::DiskFreeBytes, ScalarKind::Uint),
        // Of a Usenet download alone, but for the last, which an upload has too.
        fact(JobFact::Health, ScalarKind::Uint),
        fact(JobFact::FailedBytes, ScalarKind::Uint),
        fact(JobFact::TotalFiles, ScalarKind::Uint),
        fact(JobFact::CompletedFiles, ScalarKind::Uint),
        fact(JobFact::RemainingParFiles, ScalarKind::Uint),
        fact(JobFact::HasPassword, ScalarKind::Bool),
        // Of an upload alone.
        fact(JobFact::TotalArticles, ScalarKind::Uint),
        fact(JobFact::PostedArticles, ScalarKind::Uint),
        fact(JobFact::AcceptedArticles, ScalarKind::Uint),
        fact(JobFact::FailedTries, ScalarKind::Uint),
        fact(JobFact::Reposts, ScalarKind::Uint),
        fact(JobFact::Profile, ScalarKind::Text),
        fact(JobFact::ErrorCode, ScalarKind::Text),
        // Of a torrent made from another job's files alone.
        FieldSpec {
            choices: JobCrossSeedSource::NAMES,
            ..fact(JobFact::CrossSeedSource, ScalarKind::Text)
        },
        FieldSpec {
            choices: JobCrossSeedOrigin::NAMES,
            ..fact(JobFact::CrossSeedOrigin, ScalarKind::Text)
        },
        fact(JobFact::CrossSeedPartial, ScalarKind::Bool),
    ];
    type Head = JobHead;
    const HEADS: &'static [HeadSpec<JobHead>] = &[
        head(JobHead::AddTags, TAGS),
        head(JobHead::RemoveTags, TAGS),
        head(JobHead::SetUploadLimit, RATE),
        head(JobHead::SetDownloadLimit, RATE),
        head(JobHead::Pause, HeadKind::Flag),
        head(JobHead::Resume, HeadKind::Flag),
        head(JobHead::StopSeeding, HeadKind::Flag),
        head(
            JobHead::RunScript,
            HeadKind::Text {
                max_len: MAX_SCRIPT_BYTES,
            },
        ),
        head(JobHead::SearchCrossSeeds, HeadKind::Flag),
    ];
    type Reason = Unmeasured;
    type Decision = JobDecision;

    fn limits() -> Limits {
        const fn at_least_one(value: usize) -> core::num::NonZeroUsize {
            core::num::NonZeroUsize::MIN.saturating_add(value - 1)
        }
        Limits {
            eval_time: Duration::from_millis(250),
            timer_check_interval: core::num::NonZeroU32::MIN.saturating_add(63),
            // Room for the largest form that can be stored. Written as Rego,
            // a text grows to at most twice its length and a set is one line.
            source_bytes: at_least_one(160 * 1024),
            source_lines: at_least_one(200),
            source_columns: core::num::NonZeroU32::MIN.saturating_add(20_000 - 1),
            input_bytes: 64 * 1024,
        }
    }

    fn decide(heads: &Heads<'_, Self>) -> Result<JobDecision, OutputProblem<JobHead>> {
        let add_tags = tags(heads, JobHead::AddTags)?;
        let remove_tags = tags(heads, JobHead::RemoveTags)?;
        if remove_tags.iter().any(|tag| add_tags.contains(tag)) {
            return Err(refused(JobHead::RemoveTags));
        }
        let hold = if heads.flag(JobHead::Pause)? {
            Some(Hold::Pause)
        } else if heads.flag(JobHead::Resume)? {
            Some(Hold::Resume)
        } else {
            None
        };
        Ok(JobDecision {
            add_tags,
            remove_tags,
            upload_limit: heads.uint(JobHead::SetUploadLimit)?.map(RateLimit::new),
            download_limit: heads.uint(JobHead::SetDownloadLimit)?.map(RateLimit::new),
            hold,
            stop_seeding: heads.flag(JobHead::StopSeeding)?,
            run_script: heads.text(JobHead::RunScript)?.map(Arc::from),
            search_cross_seeds: heads.flag(JobHead::SearchCrossSeeds)?,
        })
    }

    fn form_problems(outputs: &[FormOutput<'_, JobHead>]) -> Vec<RowProblem> {
        let find = |head: JobHead| outputs.iter().find(|output| output.head == head);
        let mut problems = Vec::new();
        let mut added = Vec::new();
        for (head, both_ways) in [(JobHead::AddTags, false), (JobHead::RemoveTags, true)] {
            let Some(output) = find(head) else { continue };
            let Scalar::TextList(items) = output.value else {
                continue;
            };
            for item in items.iter() {
                let problem = match read_tag(item) {
                    Err(problem) => problem,
                    Ok(tag) if both_ways && added.contains(&tag) => Problem::Duplicate,
                    Ok(tag) => {
                        if !both_ways {
                            added.push(tag);
                        }
                        continue;
                    }
                };
                problems.push(RowProblem {
                    row: output.row,
                    problem,
                });
            }
        }
        if let (Some(pause), Some(resume)) = (find(JobHead::Pause), find(JobHead::Resume)) {
            problems.push(RowProblem {
                row: pause.row.max(resume.row),
                problem: Problem::Duplicate,
            });
        }
        problems
    }
}

fn refused(head: JobHead) -> OutputProblem<JobHead> {
    OutputProblem {
        head,
        kind: OutputProblemKind::Refused,
    }
}

/// A tag as it is kept: trimmed. An empty one, or one with a comma, is no tag.
fn read_tag(typed: &str) -> Result<&str, Problem> {
    let tag = typed.trim();
    if tag.is_empty() {
        Err(Problem::Empty)
    } else if tag.contains(',') {
        Err(Problem::Unrepresentable)
    } else {
        Ok(tag)
    }
}

/// The tags of an output, each once.
fn tags(heads: &Heads<'_, Job>, head: JobHead) -> Result<Vec<Arc<str>>, OutputProblem<JobHead>> {
    let mut tags: Vec<Arc<str>> = Vec::new();
    for tag in heads.text_list(head)? {
        let tag = read_tag(tag).map_err(|_| refused(head))?;
        if !tags.iter().any(|known| **known == *tag) {
            tags.push(tag.into());
        }
    }
    Ok(tags)
}
