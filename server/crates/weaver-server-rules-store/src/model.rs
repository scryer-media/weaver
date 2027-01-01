// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Rules, the jobs that match them, and the codes each state is stored as. A
// stored code never changes once released.

use std::sync::Arc;

use weaver_server_db::persistence::StateError;

pub const MAX_RULES: usize = 200;
pub const MAX_REGO_BYTES: usize = 262_144;
pub const MAX_BUILDER_MODEL_BYTES: usize = 65_536;
pub const MAX_NAME_BYTES: usize = 120;
pub const MAX_VALUE_TEXT_BYTES: usize = 256;
// The newest revisions of a rule's text a save keeps.
pub const KEPT_REVISIONS: u32 = 20;
// The most actions one transaction deletes with their rule. A caller that
// prunes the record gives the same.
pub const PRUNE_BATCH: u32 = 500;
// The most rows one page holds.
pub const MAX_PAGE: u32 = 200;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RuleId(pub u32);

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Revision(pub u32);

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct JobId(pub u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ActionId(pub u64);

// What a rule judges.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RuleFamily {
    Job,
}

impl RuleFamily {
    pub const ALL: [Self; 1] = [Self::Job];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Job => "job",
        }
    }

    pub fn parse(code: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|known| known.as_str() == code)
    }
}

// What a rule does with what it matches.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RuleMode {
    Disabled,
    // Matches are recorded and nothing is applied.
    DryRun,
    Enabled,
}

impl RuleMode {
    pub const ALL: [Self; 3] = [Self::Disabled, Self::DryRun, Self::Enabled];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Disabled => "disabled",
            Self::DryRun => "dry_run",
            Self::Enabled => "enabled",
        }
    }

    pub fn parse(code: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|known| known.as_str() == code)
    }
}

// Why a rule was put back to a dry run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DryRunReason {
    // Its text was saved.
    Edited,
    // It matched more jobs than were confirmed.
    MassMatch,
    // It was enabled in a backup that was restored, without its matches.
    Restored,
}

impl DryRunReason {
    pub const ALL: [Self; 3] = [Self::Edited, Self::MassMatch, Self::Restored];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Edited => "edited",
            Self::MassMatch => "mass_match",
            Self::Restored => "restored",
        }
    }

    pub fn parse(code: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|known| known.as_str() == code)
    }
}

// Where a job that matches a rule stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CandidateState {
    Matched,
    // Its grace period is running.
    Waiting,
    Acted,
}

impl CandidateState {
    pub const ALL: [Self; 3] = [Self::Matched, Self::Waiting, Self::Acted];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Matched => "matched",
            Self::Waiting => "waiting",
            Self::Acted => "acted",
        }
    }

    pub fn parse(code: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|known| known.as_str() == code)
    }
}

// What a rule did to a job.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ActionKind {
    // Its value is the tag.
    AddTag,
    // Its value is the tag.
    RemoveTag,
    // Its value is in bytes per second.
    SetUploadLimit,
    // Its value is in bytes per second.
    SetDownloadLimit,
    Pause,
    Resume,
    StopSeeding,
    // Its value is the script's name.
    RunScript,
    SearchCrossSeeds,
}

impl ActionKind {
    pub const ALL: [Self; 9] = [
        Self::AddTag,
        Self::RemoveTag,
        Self::SetUploadLimit,
        Self::SetDownloadLimit,
        Self::Pause,
        Self::Resume,
        Self::StopSeeding,
        Self::RunScript,
        Self::SearchCrossSeeds,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::AddTag => "add_tag",
            Self::RemoveTag => "remove_tag",
            Self::SetUploadLimit => "set_upload_limit",
            Self::SetDownloadLimit => "set_download_limit",
            Self::Pause => "pause",
            Self::Resume => "resume",
            Self::StopSeeding => "stop_seeding",
            Self::RunScript => "run_script",
            Self::SearchCrossSeeds => "search_cross_seeds",
        }
    }

    pub fn parse(code: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|known| known.as_str() == code)
    }
}

// How an action came out.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ActionResult {
    Applied,
    NoMatchAtExecution,
    UnknownAtExecution,
    // The output does not apply to this kind of job.
    NotApplicable,
    JobGone,
    Failed,
}

impl ActionResult {
    pub const ALL: [Self; 6] = [
        Self::Applied,
        Self::NoMatchAtExecution,
        Self::UnknownAtExecution,
        Self::NotApplicable,
        Self::JobGone,
        Self::Failed,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Applied => "applied",
            Self::NoMatchAtExecution => "no_match_at_execution",
            Self::UnknownAtExecution => "unknown_at_execution",
            Self::NotApplicable => "not_applicable",
            Self::JobGone => "job_gone",
            Self::Failed => "failed",
        }
    }

    pub fn parse(code: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|known| known.as_str() == code)
    }
}

// What an action set, as its kind takes it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ActionValue {
    None,
    Uint(u64),
    Text(String),
}

// The count of matches the operator confirmed, and the revision they saw.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Confirmed {
    pub revision: Revision,
    pub count: u32,
}

// One rule as listed: none of its text.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RuleRow {
    pub id: RuleId,
    pub name: String,
    pub family: RuleFamily,
    pub mode: RuleMode,
    pub dry_run_reason: Option<DryRunReason>,
    pub revision: Revision,
    // Its place among the rules, dense from 0.
    pub position: u32,
    pub max_actions_per_run: u32,
    pub grace_seconds: u32,
    pub confirmed: Option<Confirmed>,
    // Milliseconds since the Unix epoch.
    pub created_at_ms: i64,
    // When its name, limits, text or mode was last set.
    pub updated_at_ms: i64,
}

// One revision of a rule's text.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RuleSource {
    pub rule_id: RuleId,
    pub revision: Revision,
    pub rego: String,
    pub source_hash: [u8; 32],
    // The form the text was made with; none for a rule written as text.
    pub builder_model: Option<Vec<u8>>,
    pub created_at_ms: i64,
}

// The text in force of a rule that is not disabled.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LoadedSource {
    pub rule_id: RuleId,
    pub revision: Revision,
    pub mode: RuleMode,
    pub position: u32,
    pub rego: String,
}

// A job that matches a rule.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Candidate {
    pub rule_id: RuleId,
    pub job_id: JobId,
    pub revision: Revision,
    pub state: CandidateState,
    pub first_match_ms: i64,
    // When its wait ends; given only while it waits.
    pub due_ms: Option<i64>,
}

// One thing a rule did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Action {
    pub id: ActionId,
    pub rule_id: RuleId,
    pub revision: Revision,
    pub job_id: JobId,
    pub kind: ActionKind,
    pub value: ActionValue,
    pub result: ActionResult,
    pub at_ms: i64,
}

// An action to record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewAction {
    pub rule_id: RuleId,
    pub revision: Revision,
    pub job_id: JobId,
    pub kind: ActionKind,
    pub value: ActionValue,
    pub result: ActionResult,
    pub at_ms: i64,
}

// Whose actions a page lists.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ActionFilter {
    All,
    Rule(RuleId),
    Job(JobId),
}

// A column whose stored value is checked as it is read, or whose new value is
// checked as it is written.
// A script of the operator's to run for a job.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct ScriptRun {
    pub job: JobId,
    // The rule that decided it.
    pub rule: RuleId,
    pub instance_id: Arc<str>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum StoredColumn {
    RuleId,
    RuleName,
    RuleFamily,
    RuleMode,
    RuleDryRunReason,
    RuleRevision,
    RulePosition,
    RuleMaxActions,
    RuleGraceSeconds,
    RuleConfirmedRevision,
    RuleConfirmedCount,
    SourceRevision,
    SourceRego,
    SourceHash,
    CandidateRuleId,
    CandidateJobId,
    CandidateRevision,
    CandidateState,
    ActionId,
    ActionRuleId,
    ActionRevision,
    ActionJobId,
    ActionKind,
    ActionValueUint,
    ActionValueText,
    ActionResult,
    ScriptRunRuleId,
    ScriptRunJobId,
}

impl StoredColumn {
    pub const fn table(self) -> &'static str {
        match self {
            Self::RuleId
            | Self::RuleName
            | Self::RuleFamily
            | Self::RuleMode
            | Self::RuleDryRunReason
            | Self::RuleRevision
            | Self::RulePosition
            | Self::RuleMaxActions
            | Self::RuleGraceSeconds
            | Self::RuleConfirmedRevision
            | Self::RuleConfirmedCount => "rules",
            Self::SourceRevision | Self::SourceRego | Self::SourceHash => "rule_sources",
            Self::CandidateRuleId
            | Self::CandidateJobId
            | Self::CandidateRevision
            | Self::CandidateState => "rule_candidates",
            Self::ActionId
            | Self::ActionRuleId
            | Self::ActionRevision
            | Self::ActionJobId
            | Self::ActionKind
            | Self::ActionValueUint
            | Self::ActionValueText
            | Self::ActionResult => "rule_actions",
            Self::ScriptRunRuleId | Self::ScriptRunJobId => "rule_script_runs",
        }
    }

    pub const fn name(self) -> &'static str {
        match self {
            Self::RuleId | Self::ActionId => "id",
            Self::RuleName => "name",
            Self::RuleFamily => "family",
            Self::RuleMode => "mode",
            Self::RuleDryRunReason => "dry_run_reason",
            Self::RuleRevision
            | Self::SourceRevision
            | Self::CandidateRevision
            | Self::ActionRevision => "revision",
            Self::RulePosition => "position",
            Self::RuleMaxActions => "max_actions_per_run",
            Self::RuleGraceSeconds => "grace_seconds",
            Self::RuleConfirmedRevision => "confirmed_revision",
            Self::RuleConfirmedCount => "confirmed_count",
            Self::SourceRego => "rego",
            Self::SourceHash => "source_hash",
            Self::CandidateRuleId | Self::ActionRuleId | Self::ScriptRunRuleId => "rule_id",
            Self::CandidateJobId | Self::ActionJobId | Self::ScriptRunJobId => "job_id",
            Self::CandidateState => "state",
            Self::ActionKind => "kind",
            Self::ActionValueUint => "value_uint",
            Self::ActionValueText => "value_text",
            Self::ActionResult => "result",
        }
    }
}

impl std::fmt::Display for StoredColumn {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}.{}", self.table(), self.name())
    }
}

// A stored value this build does not take.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StoredValue {
    Code(String),
    Number(i64),
    // The bytes of a value of the wrong length.
    Length(usize),
    // None where the rest of the row needs one.
    Missing,
}

impl std::fmt::Display for StoredValue {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Code(code) => write!(f, "{code:?}"),
            Self::Number(number) => write!(f, "{number}"),
            Self::Length(length) => write!(f, "{length} bytes"),
            Self::Missing => f.write_str("nothing"),
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum RulesStoreError {
    #[error(transparent)]
    State(#[from] StateError),
    #[error("there is no such rule or revision")]
    NotFound,
    #[error("another rule has this name")]
    NameTaken,
    #[error("a rule's name is 1 to {MAX_NAME_BYTES} bytes with no control characters")]
    NameInvalid,
    #[error("{column} does not take a NUL byte")]
    NulByte { column: StoredColumn },
    #[error("there are {MAX_RULES} rules already")]
    TooManyRules,
    #[error("a rule's text is {size} bytes, over the {limit} byte bound")]
    RegoTooLarge { size: usize, limit: usize },
    #[error("a rule's form is {size} bytes, over the {limit} byte bound")]
    BuilderModelTooLarge { size: usize, limit: usize },
    #[error("an action's text is over the {MAX_VALUE_TEXT_BYTES} byte bound")]
    ValueTextTooLong,
    #[error("the value given is not one {} takes", .kind.as_str())]
    ValueMismatch { kind: ActionKind },
    #[error("the rule is at revision {}, not {}", .found.0, .expected.0)]
    RevisionConflict { expected: Revision, found: Revision },
    #[error("the rule has no revision numbers left")]
    RevisionsExhausted,
    #[error("the reason or confirmation given does not go with mode {}", .mode.as_str())]
    ModeMismatch { mode: RuleMode },
    #[error("a due time goes with a waiting match and no other, not with {}", .state.as_str())]
    DueMismatch { state: CandidateState },
    #[error("there is no such position among the rules")]
    PositionOutOfRange,
    #[error("a page is at most {MAX_PAGE} rows")]
    PageTooLarge,
    #[error("{value} is too large for {column}")]
    NumberTooLarge { column: StoredColumn, value: u64 },
    #[error("{column} holds {value}, which is not valid")]
    UnknownStored {
        column: StoredColumn,
        value: StoredValue,
    },
}
