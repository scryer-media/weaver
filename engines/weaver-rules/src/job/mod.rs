// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Rules about one job: a torrent, a Usenet download, or an upload of either
//! kind.

use core::num::NonZeroU64;
use core::time::Duration;
use std::sync::Arc;

use crate::builder::{FormOutput, Problem, RowProblem};
use crate::family::{Family, Field, Head, HeadKind};
use crate::limits::Limits;
use crate::output::{Heads, OutputProblem, OutputProblemKind};
use crate::value::{Scalar, ScalarKind};

mod templates;

pub use templates::{Template, templates};

/// Most tags one rule may add, and most it may remove.
pub const MAX_TAGS: usize = 16;
/// Bytes in a tag.
pub const MAX_TAG_BYTES: usize = 64;
/// The highest rate a rule may set, in bytes per second.
pub const MAX_RATE: u64 = 1 << 40;
/// Bytes in the name of a script.
pub const MAX_SCRIPT_BYTES: usize = 120;

const KINDS: &[&str] = &["torrent", "usenet", "usenet_upload", "torrent_upload"];
const SOURCES: &[&str] = &["magnet", "metainfo"];
const VERSIONS: &[&str] = &["v1", "v2", "hybrid"];
/// Who paused it.
const PAUSERS: &[&str] = &["manual", "scheduled", "speed_test", "wifi"];
const TRACKER_STATUSES: &[&str] = &[
    "not_contacted",
    "working",
    "not_working",
    "tracker_error",
    "unreachable",
    "disabled",
    "unsupported",
];
const STATES: &[&str] = &[
    "queued",
    "checking",
    "fetching_metadata",
    "downloading",
    "stalled",
    "needs_certificate",
    "seeding",
    "paused",
    "files_missing",
    "stopped",
    "moving",
    "processing",
    "complete",
    "partial",
    "failed",
    "preparing",
    "posting",
    "held",
    "posted",
    "cancelled",
    "created",
];

/// The family of rules about jobs.
#[derive(Debug)]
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

const fn field(name: &'static str, kind: ScalarKind) -> Field {
    Field {
        name,
        kind,
        choices: &[],
        missing: false,
    }
}

const fn fact(name: &'static str, kind: ScalarKind) -> Field {
    Field {
        missing: true,
        ..field(name, kind)
    }
}

const fn head(name: &'static str, kind: HeadKind) -> Head {
    Head {
        name,
        kind,
        destructive: false,
    }
}

const TAGS: HeadKind = HeadKind::TextList {
    max_items: MAX_TAGS,
    max_len: MAX_TAG_BYTES,
};
const RATE: HeadKind = HeadKind::Uint { max: MAX_RATE };

impl Family for Job {
    const NAME: &'static str = "job";
    const SUBJECT: &'static str = "job";
    const FIELDS: &'static [Field] = &[
        Field {
            choices: KINDS,
            ..field("kind", ScalarKind::Text)
        },
        field("name", ScalarKind::Text),
        // Empty when the job has none.
        field("category", ScalarKind::Text),
        field("tags", ScalarKind::TextList),
        Field {
            choices: STATES,
            ..field("state", ScalarKind::Text)
        },
        field("private", ScalarKind::Bool),
        field("size_bytes", ScalarKind::Uint),
        field("progress_percent", ScalarKind::Uint),
        field("age_hours", ScalarKind::Uint),
    ];
    const FACTS: &'static [Field] = &[
        // What was moved, and how fast.
        fact("ratio", ScalarKind::Float),
        fact("uploaded_bytes", ScalarKind::Uint),
        fact("downloaded_bytes", ScalarKind::Uint),
        fact("run_uploaded_bytes", ScalarKind::Uint),
        fact("run_downloaded_bytes", ScalarKind::Uint),
        fact("wasted_bytes", ScalarKind::Uint),
        fact("have_bytes", ScalarKind::Uint),
        fact("wanted_bytes", ScalarKind::Uint),
        fact("remaining_bytes", ScalarKind::Uint),
        fact("upload_bps", ScalarKind::Uint),
        fact("download_bps", ScalarKind::Uint),
        fact("upload_avg_bps", ScalarKind::Uint),
        fact("download_avg_bps", ScalarKind::Uint),
        fact("eta_seconds", ScalarKind::Uint),
        fact("upload_limit", ScalarKind::Uint),
        fact("download_limit", ScalarKind::Uint),
        // Peers it is connected to, and the whole swarm.
        fact("peers", ScalarKind::Uint),
        fact("peers_seeding", ScalarKind::Uint),
        fact("peers_leeching", ScalarKind::Uint),
        fact("max_peers", ScalarKind::Uint),
        fact("swarm_seeds", ScalarKind::Uint),
        fact("swarm_leechers", ScalarKind::Uint),
        // How long, or how long ago.
        fact("active_hours", ScalarKind::Uint),
        fact("seeding_hours", ScalarKind::Uint),
        fact("consecutive_seeding_hours", ScalarKind::Uint),
        fact("idle_hours", ScalarKind::Uint),
        fact("completed_hours", ScalarKind::Uint),
        fact("last_seen_complete_hours", ScalarKind::Uint),
        // Of a torrent alone.
        fact("seeding_goal_met", ScalarKind::Bool),
        fact("forced", ScalarKind::Bool),
        fact("cross_seed", ScalarKind::Bool),
        Field {
            choices: SOURCES,
            ..fact("source", ScalarKind::Text)
        },
        Field {
            choices: VERSIONS,
            ..fact("version", ScalarKind::Text)
        },
        fact("infohash", ScalarKind::Text),
        fact("original_name", ScalarKind::Text),
        fact("comment", ScalarKind::Text),
        fact("created_by", ScalarKind::Text),
        fact("tracker_hosts", ScalarKind::TextList),
        Field {
            choices: TRACKER_STATUSES,
            ..fact("tracker_statuses", ScalarKind::TextList)
        },
        fact("tracker_rule", ScalarKind::Text),
        fact("queue_position", ScalarKind::Uint),
        // What holds it, and where it is.
        Field {
            choices: PAUSERS,
            ..fact("paused_by", ScalarKind::Text)
        },
        fact("storage_dir", ScalarKind::Text),
        fact("disk_free_bytes", ScalarKind::Uint),
        // Of a Usenet download alone, but for the last, which an upload has too.
        fact("health", ScalarKind::Uint),
        fact("failed_bytes", ScalarKind::Uint),
        fact("total_files", ScalarKind::Uint),
        fact("completed_files", ScalarKind::Uint),
        fact("remaining_par_files", ScalarKind::Uint),
        fact("has_password", ScalarKind::Bool),
        // Of an upload alone.
        fact("total_articles", ScalarKind::Uint),
        fact("posted_articles", ScalarKind::Uint),
        fact("accepted_articles", ScalarKind::Uint),
        fact("failed_tries", ScalarKind::Uint),
        fact("reposts", ScalarKind::Uint),
        fact("profile", ScalarKind::Text),
        fact("error_code", ScalarKind::Text),
    ];
    const HEADS: &'static [Head] = &[
        head("add_tags", TAGS),
        head("remove_tags", TAGS),
        head("set_upload_limit", RATE),
        head("set_download_limit", RATE),
        head("pause", HeadKind::Flag),
        head("resume", HeadKind::Flag),
        head("stop_seeding", HeadKind::Flag),
        head(
            "run_script",
            HeadKind::Text {
                max_len: MAX_SCRIPT_BYTES,
            },
        ),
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

    fn decide(heads: &Heads<'_>) -> Result<JobDecision, OutputProblem> {
        let add_tags = tags(heads, "add_tags")?;
        let remove_tags = tags(heads, "remove_tags")?;
        if remove_tags.iter().any(|tag| add_tags.contains(tag)) {
            return Err(refused("remove_tags"));
        }
        let hold = if heads.flag("pause")? {
            Some(Hold::Pause)
        } else if heads.flag("resume")? {
            Some(Hold::Resume)
        } else {
            None
        };
        Ok(JobDecision {
            add_tags,
            remove_tags,
            upload_limit: heads.uint("set_upload_limit")?.map(RateLimit::new),
            download_limit: heads.uint("set_download_limit")?.map(RateLimit::new),
            hold,
            stop_seeding: heads.flag("stop_seeding")?,
            run_script: heads.text("run_script")?.map(Arc::from),
        })
    }

    fn form_problems(outputs: &[FormOutput<'_>]) -> Vec<RowProblem> {
        let find = |head| outputs.iter().find(|output| output.head == head);
        let mut problems = Vec::new();
        let mut added = Vec::new();
        for (head, both_ways) in [("add_tags", false), ("remove_tags", true)] {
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
        if let (Some(pause), Some(resume)) = (find("pause"), find("resume")) {
            problems.push(RowProblem {
                row: pause.row.max(resume.row),
                problem: Problem::Duplicate,
            });
        }
        problems
    }
}

fn refused(head: &'static str) -> OutputProblem {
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
fn tags(heads: &Heads<'_>, head: &'static str) -> Result<Vec<Arc<str>>, OutputProblem> {
    let mut tags: Vec<Arc<str>> = Vec::new();
    for tag in heads.text_list(head)? {
        let tag = read_tag(tag).map_err(|_| refused(head))?;
        if !tags.iter().any(|known| **known == *tag) {
            tags.push(tag.into());
        }
    }
    Ok(tags)
}
