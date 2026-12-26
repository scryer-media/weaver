// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::collections::HashMap;
use std::sync::Arc;

use async_graphql::{ComplexObject, Context, Enum, InputObject, OneofObject, Result, SimpleObject};
use chrono::{DateTime, TimeZone, Utc};
use tokio::sync::OnceCell;
use weaver_rules::builder::{
    self, Condition, DecodeError, Entry, Model, Output, Problems, RowProblem, Schema, SchemaField,
    SchemaHead,
};
use weaver_rules::job::{Hold, Job, JobDecision, JobHead, RateLimit};
use weaver_rules::{Checked, Diagnostic, Failure, HeadKind};
use weaver_server_rules::{
    EnableCounts, Health, NewSource, RuleView, RulesError, StoredForm, TryOutcome,
};
use weaver_server_rules_store::{
    Action, ActionValue, Candidate, KEPT_REVISIONS, MAX_NAME_BYTES, MAX_PAGE, MAX_RULES, Revision,
    RuleId, RuleRow, RulesStoreError,
};

use super::{RuleErrorCode, rules_error, service, store_error};
use crate::auth::not_found;
use crate::observability::spawn_blocking_with;

fn at(ms: i64) -> Option<DateTime<Utc>> {
    Utc.timestamp_millis_opt(ms).single()
}

fn number(count: usize) -> u64 {
    u64::try_from(count).unwrap_or(u64::MAX)
}

/// What a rule does with the jobs it matches.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(name = "RuleMode", remote = "weaver_server_rules_store::RuleMode")]
pub enum RuleModeGql {
    /// It judges nothing.
    Disabled,
    /// Its matches are recorded and nothing is done.
    DryRun,
    /// It acts once on each match.
    Enabled,
}

/// A mode set without a count to confirm.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(
    name = "RuleSettableMode",
    remote = "weaver_server_rules::UnconfirmedMode"
)]
pub enum RuleSettableModeGql {
    Disabled,
    DryRun,
}

/// Why a rule was put back to a dry run.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(
    name = "RuleDryRunReason",
    remote = "weaver_server_rules_store::DryRunReason"
)]
pub enum RuleDryRunReasonGql {
    /// Its text was saved.
    Edited,
    /// It matched more jobs than were confirmed.
    MassMatch,
    /// It was enabled in a backup that was restored.
    Restored,
}

/// Where a job that matches a rule stands.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(
    name = "RuleCandidateState",
    remote = "weaver_server_rules_store::CandidateState"
)]
pub enum RuleCandidateStateGql {
    Matched,
    /// Its grace period is running.
    Waiting,
    Acted,
}

/// What a rule does to a job.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(
    name = "RuleActionKind",
    remote = "weaver_server_rules_store::ActionKind"
)]
pub enum RuleActionKindGql {
    AddTag,
    RemoveTag,
    SetUploadLimit,
    SetDownloadLimit,
    Pause,
    Resume,
    StopSeeding,
    RunScript,
    SearchCrossSeeds,
}

/// How an action came out.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(
    name = "RuleActionOutcome",
    remote = "weaver_server_rules_store::ActionResult"
)]
pub enum RuleActionOutcomeGql {
    /// It was done. For a script: it was started.
    Applied,
    /// The job no longer matched when its turn came.
    NoMatchAtExecution,
    /// A fact the rule reads was unknown when its turn came.
    UnknownAtExecution,
    /// The action does not apply to this kind of job.
    NotApplicable,
    JobGone,
    Failed,
}

/// What is wrong with the text of a rule.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(name = "RuleDiagnosticCode", remote = "weaver_rules::DiagnosticCode")]
pub enum RuleDiagnosticCodeGql {
    Syntax,
    /// Over a limit on the text.
    TooLarge,
    /// Imports `input` or part of it.
    InputImport,
    /// Reads `input` as a whole.
    WholeInput,
    /// Reads the job as a whole.
    WholeSubject,
    /// Reads the facts as a whole.
    WholeFacts,
    /// Reads a field by a computed name.
    DynamicField,
    /// Reads a fact by a computed name.
    DynamicFact,
    UnknownSection,
    UnknownField,
    UnknownFact,
    /// Reads `data` outside the rule's own package.
    OutsideData,
    /// Nests or recurses too deep.
    TooDeep,
    /// Matches a regular expression that is not a literal text.
    DynamicPattern,
    /// Calls a function rules may not call.
    UnsupportedBuiltin,
    DuplicateRule,
}

/// What is wrong with a row of a form.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(name = "RuleFormProblem", remote = "weaver_rules::builder::Problem")]
pub enum RuleFormProblemGql {
    /// Nothing is picked or typed yet, or what is picked is not offered.
    Unfinished,
    NotANumber,
    NotWhole,
    Negative,
    TooLarge,
    TooLong,
    TooMany,
    Empty,
    NotAChoice,
    /// A rule cannot hold this text.
    Unrepresentable,
    Duplicate,
}

/// How the conditions of a form combine.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(name = "RuleJoin", remote = "weaver_rules::builder::Join")]
pub enum RuleJoinGql {
    All,
    Any,
}

/// What a condition may read of any job, always known. A Rego text calls it
/// by the same name in lower case, under `input.job`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(name = "RuleFieldName", remote = "weaver_rules::job::JobField")]
pub enum RuleFieldNameGql {
    Kind,
    Name,
    Category,
    Tags,
    State,
    Private,
    SizeBytes,
    ProgressPercent,
    AgeHours,
}

/// What a condition may read of a job that may be unknown. A Rego text calls
/// it by the same name in lower case, under `input.facts`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(name = "RuleFactName", remote = "weaver_rules::job::JobFact")]
pub enum RuleFactNameGql {
    Ratio,
    UploadedBytes,
    DownloadedBytes,
    RunUploadedBytes,
    RunDownloadedBytes,
    WastedBytes,
    HaveBytes,
    WantedBytes,
    RemainingBytes,
    UploadBps,
    DownloadBps,
    UploadAvgBps,
    DownloadAvgBps,
    EtaSeconds,
    UploadLimit,
    DownloadLimit,
    Peers,
    PeersSeeding,
    PeersLeeching,
    MaxPeers,
    SwarmSeeds,
    SwarmLeechers,
    ActiveHours,
    SeedingHours,
    ConsecutiveSeedingHours,
    IdleHours,
    CompletedHours,
    LastSeenCompleteHours,
    SeedingGoalMet,
    Forced,
    CrossSeed,
    Source,
    Version,
    Infohash,
    OriginalName,
    Comment,
    CreatedBy,
    TrackerHosts,
    TrackerStatuses,
    TrackerRule,
    QueuePosition,
    PausedBy,
    StorageDir,
    DiskFreeBytes,
    Health,
    FailedBytes,
    TotalFiles,
    CompletedFiles,
    RemainingParFiles,
    HasPassword,
    TotalArticles,
    PostedArticles,
    AcceptedArticles,
    FailedTries,
    Reposts,
    Profile,
    ErrorCode,
    CrossSeedSource,
    CrossSeedOrigin,
    CrossSeedPartial,
}

/// Which rule to start from it is.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(name = "RuleTemplateId", remote = "weaver_rules::job::TemplateId")]
pub enum RuleTemplateIdGql {
    TagPrivate,
    LimitUploadAfterRatio,
    StopIdleSeeds,
    PauseStalled,
    TagFailedUploads,
}

/// What a condition asks of a value.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(name = "RuleComparison", remote = "weaver_rules::builder::Comparison")]
pub enum RuleComparisonGql {
    IsTrue,
    IsFalse,
    Equals,
    NotEquals,
    GreaterThan,
    GreaterOrEqual,
    LessThan,
    LessOrEqual,
    IsOneOf,
    IsNotOneOf,
    /// A text has this part, or a list has this item.
    Contains,
    NotContains,
    ContainsAny,
    ContainsNone,
    IsEmpty,
    IsNotEmpty,
    HasValue,
    HasNoValue,
}

/// What a comparison takes beside the value it looks at.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(
    name = "RuleOperandKind",
    remote = "weaver_rules::builder::OperandKind"
)]
pub enum RuleOperandKindGql {
    None,
    /// A number, typed in `value`.
    Number,
    /// A text, in `value`.
    Text,
    /// Texts, in `values`.
    TextSet,
}

/// What a field or fact holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(name = "RuleValueKind", remote = "weaver_rules::ScalarKind")]
pub enum RuleValueKindGql {
    Bool,
    Int,
    Uint,
    Float,
    Text,
    TextList,
}

/// Why a fact is unknown.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(name = "RuleUnknownReason", remote = "weaver_rules::job::Unmeasured")]
pub enum RuleUnknownReasonGql {
    /// No tracker has answered yet.
    NoTrackerAnswer,
    /// Its source could not be read.
    NotRead,
}

/// An output a rule may set. A Rego text calls it by the same name in lower
/// case.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(name = "RuleOutputName", remote = "weaver_rules::job::JobHead")]
pub enum RuleOutputNameGql {
    AddTags,
    RemoveTags,
    SetUploadLimit,
    SetDownloadLimit,
    Pause,
    Resume,
    StopSeeding,
    RunScript,
    SearchCrossSeeds,
}

/// What is wrong with an output a rule set.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(name = "RuleOutputProblem", remote = "weaver_rules::OutputProblemKind")]
pub enum RuleOutputProblemGql {
    WrongKind,
    Negative,
    NotWhole,
    TooLarge,
    TooLong,
    TooMany,
    Refused,
}

/// The matches an operator confirmed when they enabled a rule.
#[derive(Clone, Debug, SimpleObject)]
#[graphql(name = "RuleConfirmation")]
pub struct RuleConfirmationGql {
    pub revision: u32,
    pub matches: u32,
}

// What `RulesService::list` gives of each rule beside its row.
pub(crate) type Standings = Arc<OnceCell<HashMap<RuleId, RuleView>>>;

pub(crate) fn standings(views: &[RuleView]) -> HashMap<RuleId, RuleView> {
    views
        .iter()
        .map(|view| (view.row.id, view.clone()))
        .collect()
}

/// A rule. `matches`, `lastActionAt`, `health` and `held` are read when
/// selected, once for all the rules of an answer.
#[derive(Clone, Debug, SimpleObject)]
#[graphql(name = "Rule", complex)]
pub struct RuleGql {
    pub id: u32,
    pub name: String,
    pub mode: RuleModeGql,
    /// Set while the rule is in a dry run it was put back to.
    pub dry_run_reason: Option<RuleDryRunReasonGql>,
    /// The number of its text, one more at each save.
    pub revision: u32,
    /// Its place among the rules, from 0. The first rule to decide something
    /// of a job is the one heard.
    pub position: u32,
    /// The jobs it may act on in one turn.
    pub max_actions_per_run: u32,
    /// How long a job must match before the rule acts on it.
    pub grace_seconds: u32,
    pub confirmed: Option<RuleConfirmationGql>,
    pub created_at: Option<DateTime<Utc>>,
    pub updated_at: Option<DateTime<Utc>>,
    #[graphql(skip)]
    standings: Standings,
}

impl RuleGql {
    pub(crate) fn new(row: RuleRow, standings: Standings) -> Self {
        Self {
            id: row.id.0,
            name: row.name,
            mode: row.mode.into(),
            dry_run_reason: row.dry_run_reason.map(Into::into),
            revision: row.revision.0,
            position: row.position,
            max_actions_per_run: row.max_actions_per_run,
            grace_seconds: row.grace_seconds,
            confirmed: row.confirmed.map(|confirmed| RuleConfirmationGql {
                revision: confirmed.revision.0,
                matches: confirmed.count,
            }),
            created_at: at(row.created_at_ms),
            updated_at: at(row.updated_at_ms),
            standings,
        }
    }

    async fn standing(&self, ctx: &Context<'_>) -> Result<&RuleView> {
        self.standings
            .get_or_try_init(|| async {
                let views = service(ctx)?.list().await.map_err(rules_error)?;
                Ok::<_, async_graphql::Error>(standings(&views))
            })
            .await?
            .get(&RuleId(self.id))
            .ok_or_else(|| not_found("there is no such rule"))
    }
}

impl From<RuleRow> for RuleGql {
    fn from(row: RuleRow) -> Self {
        Self::new(row, Standings::default())
    }
}

#[ComplexObject]
impl RuleGql {
    /// The jobs that match it, as last counted.
    async fn matches(&self, ctx: &Context<'_>) -> Result<u32> {
        Ok(self.standing(ctx).await?.matches)
    }

    async fn last_action_at(&self, ctx: &Context<'_>) -> Result<Option<DateTime<Utc>>> {
        Ok(self.standing(ctx).await?.last_action_ms.and_then(at))
    }

    async fn health(&self, ctx: &Context<'_>) -> Result<RuleHealthGql> {
        Ok(self.standing(ctx).await?.health.clone().into())
    }

    /// How often it was not judged for a fact that was unknown, since its
    /// text or its mode was last set.
    async fn held(&self, ctx: &Context<'_>) -> Result<Vec<RuleHeldCountGql>> {
        let standing = self.standing(ctx).await?;
        Ok(standing
            .held
            .iter()
            .map(|(reason, count)| RuleHeldCountGql {
                reason: (*reason).into(),
                count: *count,
            })
            .collect())
    }
}

/// How often a rule was held for one reason.
#[derive(Clone, Copy, Debug, SimpleObject)]
#[graphql(name = "RuleHeldCount")]
pub struct RuleHeldCountGql {
    pub reason: RuleUnknownReasonGql,
    pub count: u32,
}

/// Whether a rule works.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(name = "RuleHealthState")]
pub enum RuleHealthStateGql {
    Healthy,
    /// It did not pass its check and judges nothing.
    Refused,
    Failing,
}

/// Whether a rule works, and if not, why.
#[derive(Clone, Debug, SimpleObject)]
#[graphql(name = "RuleHealth")]
pub struct RuleHealthGql {
    pub state: RuleHealthStateGql,
    /// What its check refused, while refused.
    pub diagnostics: Vec<RuleDiagnosticGql>,
    /// Its last failure, while failing.
    pub failure: Option<RuleFailureGql>,
    /// How many failures there were since its text or its mode was last set.
    pub failures: u32,
}

impl From<Health> for RuleHealthGql {
    fn from(health: Health) -> Self {
        let (state, diagnostics, failure, failures) = match health {
            Health::Healthy => (RuleHealthStateGql::Healthy, Vec::new(), None, 0),
            Health::Refused(diagnostics) => (RuleHealthStateGql::Refused, diagnostics, None, 0),
            Health::Failing { failure, count } => (
                RuleHealthStateGql::Failing,
                Vec::new(),
                Some(failure.into()),
                count,
            ),
        };
        Self {
            state,
            diagnostics: diagnostics.into_iter().map(Into::into).collect(),
            failure,
            failures,
        }
    }
}

/// How a rule failed.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(name = "RuleFailureKind")]
pub enum RuleFailureKindGql {
    TimeLimit,
    Runtime,
    /// An output it set is not one it may set.
    Output,
    /// The job has more to read than a rule is given.
    InputTooLarge,
}

/// A rule that failed for a job.
#[derive(Clone, Debug, SimpleObject)]
#[graphql(name = "RuleFailure")]
pub struct RuleFailureGql {
    pub kind: RuleFailureKindGql,
    pub output: Option<RuleOutputNameGql>,
    pub output_problem: Option<RuleOutputProblemGql>,
    pub size_bytes: Option<u64>,
    pub limit_bytes: Option<u64>,
}

impl From<Failure<JobHead>> for RuleFailureGql {
    fn from(failure: Failure<JobHead>) -> Self {
        let plain = |kind| Self {
            kind,
            output: None,
            output_problem: None,
            size_bytes: None,
            limit_bytes: None,
        };
        match failure {
            Failure::TimeLimit => plain(RuleFailureKindGql::TimeLimit),
            Failure::Runtime => plain(RuleFailureKindGql::Runtime),
            Failure::Output(problem) => Self {
                output: Some(problem.head.into()),
                output_problem: Some(problem.kind.into()),
                ..plain(RuleFailureKindGql::Output)
            },
            Failure::InputTooLarge { size, limit } => Self {
                size_bytes: Some(number(size)),
                limit_bytes: Some(number(limit)),
                ..plain(RuleFailureKindGql::InputTooLarge)
            },
        }
    }
}

/// Put in a request's data to leave what quotes a rule's text out of its
/// answer: a diagnostics bundle is read by people other than the admin who
/// made it.
pub struct HideRuleText;

/// One thing wrong with the text of a rule.
#[derive(Clone, Debug, SimpleObject)]
#[graphql(name = "RuleDiagnostic", complex)]
pub struct RuleDiagnosticGql {
    pub code: RuleDiagnosticCodeGql,
    /// From 1.
    pub line: Option<u32>,
    /// The character in the line, from 1.
    pub column: Option<u32>,
    #[graphql(skip)]
    pub text: String,
}

#[ComplexObject]
impl RuleDiagnosticGql {
    /// To show. Decide on `code`.
    async fn text(&self, ctx: &Context<'_>) -> &str {
        match ctx.data_opt::<HideRuleText>() {
            Some(HideRuleText) => "",
            None => &self.text,
        }
    }
}

impl From<Diagnostic> for RuleDiagnosticGql {
    fn from(diagnostic: Diagnostic) -> Self {
        Self {
            code: diagnostic.code().into(),
            line: diagnostic.line,
            column: diagnostic.column,
            text: diagnostic.cause.to_string(),
        }
    }
}

/// What is wrong with one row of a form.
#[derive(Clone, Copy, Debug, SimpleObject)]
#[graphql(name = "RuleRowProblem")]
pub struct RuleRowProblemGql {
    /// From 0.
    pub row: u64,
    pub problem: RuleFormProblemGql,
}

impl From<RowProblem> for RuleRowProblemGql {
    fn from(problem: RowProblem) -> Self {
        Self {
            row: number(problem.row),
            problem: problem.problem.into(),
        }
    }
}

/// What is wrong with a form.
#[derive(Clone, Debug, SimpleObject)]
#[graphql(name = "RuleFormProblems")]
pub struct RuleFormProblemsGql {
    pub conditions: Vec<RuleRowProblemGql>,
    pub outputs: Vec<RuleRowProblemGql>,
    /// What is wrong with the form as a whole.
    pub whole: Option<RuleFormProblemGql>,
}

/// Why a rule was not taken: its text or its form, whichever was given.
#[derive(Clone, Debug, Default, SimpleObject)]
#[graphql(name = "RuleRefusal")]
pub struct RuleRefusalGql {
    pub diagnostics: Vec<RuleDiagnosticGql>,
    pub form: Option<RuleFormProblemsGql>,
}

impl From<Vec<Diagnostic>> for RuleRefusalGql {
    fn from(diagnostics: Vec<Diagnostic>) -> Self {
        Self {
            diagnostics: diagnostics.into_iter().map(Into::into).collect(),
            form: None,
        }
    }
}

impl From<Problems> for RuleRefusalGql {
    fn from(problems: Problems) -> Self {
        Self {
            diagnostics: Vec::new(),
            form: Some(RuleFormProblemsGql {
                conditions: problems.conditions.into_iter().map(Into::into).collect(),
                outputs: problems.outputs.into_iter().map(Into::into).collect(),
                whole: problems.whole.map(Into::into),
            }),
        }
    }
}

/// `outcome`, or what the check refused in the rule given.
pub(crate) fn or_refusal<T>(
    outcome: std::result::Result<T, RulesError>,
) -> Result<std::result::Result<T, RuleRefusalGql>> {
    match outcome {
        Ok(value) => Ok(Ok(value)),
        Err(RulesError::Refused(diagnostics)) => Ok(Err(diagnostics.into())),
        Err(RulesError::Form(problems)) => Ok(Err(problems.into())),
        Err(error) => Err(rules_error(error)),
    }
}

/// What a rule reads of a job.
#[derive(Clone, Debug, SimpleObject)]
#[graphql(name = "RuleReads")]
pub struct RuleReadsGql {
    pub fields: Vec<RuleFieldNameGql>,
    pub facts: Vec<RuleFactNameGql>,
}

impl From<Checked<Job>> for RuleReadsGql {
    fn from(checked: Checked<Job>) -> Self {
        Self {
            fields: checked.reads.fields.into_iter().map(Into::into).collect(),
            facts: checked.reads.facts.into_iter().map(Into::into).collect(),
        }
    }
}

/// What the check of a rule found. Nothing is stored.
#[derive(Clone, Debug, SimpleObject)]
#[graphql(name = "RuleCheck")]
pub struct RuleCheckGql {
    pub passed: bool,
    /// The text of the rule. A form is written as one; absent when it cannot
    /// be.
    pub rego: Option<String>,
    pub reads: Option<RuleReadsGql>,
    /// Set when it did not pass.
    pub refusal: Option<RuleRefusalGql>,
}

/// A rule that was stored, or why it was not. Exactly one is set.
#[derive(Clone, Debug, SimpleObject)]
#[graphql(name = "RuleSaveResult")]
pub struct RuleSaveResultGql {
    pub rule: Option<RuleGql>,
    pub refusal: Option<RuleRefusalGql>,
}

impl RuleSaveResultGql {
    pub(crate) fn of(saved: std::result::Result<RuleRow, RulesError>) -> Result<Self> {
        Ok(match or_refusal(saved)? {
            Ok(row) => Self {
                rule: Some(row.into()),
                refusal: None,
            },
            Err(refusal) => Self {
                rule: None,
                refusal: Some(refusal),
            },
        })
    }
}

/// One condition of a form. It reads `field` or `fact`: exactly one is set.
#[derive(Clone, Debug, SimpleObject, InputObject)]
#[graphql(name = "RuleCondition", input_name = "RuleConditionInput")]
pub struct RuleConditionGql {
    pub field: Option<RuleFieldNameGql>,
    pub fact: Option<RuleFactNameGql>,
    pub comparison: RuleComparisonGql,
    /// What a number or a text is compared to, as typed.
    #[graphql(default)]
    pub value: String,
    /// What a set is compared to.
    #[graphql(default)]
    pub values: Vec<String>,
}

/// One output of a form.
#[derive(Clone, Debug, SimpleObject, InputObject)]
#[graphql(name = "RuleOutput", input_name = "RuleOutputInput")]
pub struct RuleOutputGql {
    pub name: RuleOutputNameGql,
    /// What a number or a text is set to, as typed.
    #[graphql(default)]
    pub value: String,
    /// What a list is set to.
    #[graphql(default)]
    pub values: Vec<String>,
}

/// A rule as a form.
#[derive(Clone, Debug, SimpleObject, InputObject)]
#[graphql(name = "RuleModel", input_name = "RuleModelInput")]
pub struct RuleModelGql {
    pub join: RuleJoinGql,
    pub conditions: Vec<RuleConditionGql>,
    pub outputs: Vec<RuleOutputGql>,
}

// An entry on the wire: `field` or `fact`, the other absent.
fn named(entry: Entry<Job>) -> (Option<RuleFieldNameGql>, Option<RuleFactNameGql>) {
    match entry {
        Entry::Field(field) => (Some(field.into()), None),
        Entry::Fact(fact) => (None, Some(fact.into())),
    }
}

impl From<Model<Job>> for RuleModelGql {
    fn from(model: Model<Job>) -> Self {
        Self {
            join: model.join.into(),
            conditions: model
                .conditions
                .into_iter()
                .map(|condition| {
                    let (field, fact) = named(condition.entry);
                    RuleConditionGql {
                        field,
                        fact,
                        comparison: condition.comparison.into(),
                        value: condition.value,
                        values: condition.values,
                    }
                })
                .collect(),
            outputs: model
                .outputs
                .into_iter()
                .map(|output| RuleOutputGql {
                    name: output.head.into(),
                    value: output.value,
                    values: output.values,
                })
                .collect(),
        }
    }
}

impl TryFrom<RuleModelGql> for Model<Job> {
    type Error = async_graphql::Error;

    fn try_from(model: RuleModelGql) -> Result<Self> {
        let conditions = model
            .conditions
            .into_iter()
            .map(|condition| {
                let entry = match (condition.field, condition.fact) {
                    (Some(field), None) => Entry::Field(field.into()),
                    (None, Some(fact)) => Entry::Fact(fact.into()),
                    (None, None) | (Some(_), Some(_)) => {
                        return Err(super::refused(
                            RuleErrorCode::FieldUnknown,
                            "a condition reads one field or one fact",
                        ));
                    }
                };
                Ok(Condition {
                    entry,
                    comparison: condition.comparison.into(),
                    value: condition.value,
                    values: condition.values,
                })
            })
            .collect::<Result<_>>()?;
        let outputs = model
            .outputs
            .into_iter()
            .map(|output| Output {
                head: output.name.into(),
                value: output.value,
                values: output.values,
            })
            .collect();
        Ok(Self {
            join: model.join.into(),
            conditions,
            outputs,
        })
    }
}

/// What a rule says: exactly one of a form or a text.
#[derive(Clone, Debug, OneofObject)]
#[graphql(name = "RuleSourceInput")]
pub enum RuleSourceInput {
    /// A form. Its text is written from it.
    Model(RuleModelGql),
    /// A Rego text.
    Rego(String),
}

impl TryFrom<RuleSourceInput> for NewSource {
    type Error = async_graphql::Error;

    fn try_from(source: RuleSourceInput) -> Result<Self> {
        Ok(match source {
            RuleSourceInput::Model(model) => Self::Model(model.try_into()?),
            RuleSourceInput::Rego(text) => Self::Rego(text),
        })
    }
}

/// A rule to create.
#[derive(Clone, Debug, InputObject)]
#[graphql(name = "CreateRuleInput")]
pub struct CreateRuleInput {
    pub name: String,
    pub source: RuleSourceInput,
    /// The jobs it may act on in one turn, at least 1.
    pub max_actions_per_run: u32,
    /// How long a job must match before the rule acts on it.
    pub grace_seconds: u32,
}

/// Why a rule cannot be shown as a form.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(name = "RuleFormMissing")]
pub enum RuleFormMissingGql {
    /// It was written as text.
    WrittenAsText,
    /// Its form was stored by another version of Weaver.
    UnknownVersion,
    Truncated,
    TooLarge,
    UnknownCode,
    NotText,
    Trailing,
}

impl From<DecodeError> for RuleFormMissingGql {
    fn from(error: DecodeError) -> Self {
        match error {
            DecodeError::UnknownVersion => Self::UnknownVersion,
            DecodeError::Truncated => Self::Truncated,
            DecodeError::TooLarge => Self::TooLarge,
            DecodeError::UnknownCode { .. } => Self::UnknownCode,
            DecodeError::NotText => Self::NotText,
            DecodeError::Trailing => Self::Trailing,
        }
    }
}

/// The form a rule was made with, or why there is none. Exactly one is set.
#[derive(Clone, Debug, SimpleObject)]
#[graphql(name = "RuleForm")]
pub struct RuleFormGql {
    pub model: Option<RuleModelGql>,
    pub missing: Option<RuleFormMissingGql>,
}

impl From<StoredForm> for RuleFormGql {
    fn from(form: StoredForm) -> Self {
        let missing = |missing| Self {
            model: None,
            missing: Some(missing),
        };
        match form {
            StoredForm::None => missing(RuleFormMissingGql::WrittenAsText),
            StoredForm::Model(model) => Self {
                model: Some(model.into()),
                missing: None,
            },
            StoredForm::Unreadable(error) => missing(error.into()),
        }
    }
}

/// An older text of a rule, or the one in force.
#[derive(Clone, Debug, SimpleObject)]
#[graphql(name = "RuleRevision")]
pub struct RuleRevisionGql {
    pub revision: u32,
    pub rego: String,
    pub form: RuleFormGql,
    pub created_at: Option<DateTime<Utc>>,
}

/// A rule with its text.
#[derive(Clone, Debug, SimpleObject)]
#[graphql(name = "RuleDetail", complex)]
pub struct RuleDetailGql {
    pub rule: RuleGql,
    pub rego: String,
    pub form: RuleFormGql,
}

impl From<weaver_server_rules::RuleDetail> for RuleDetailGql {
    fn from(detail: weaver_server_rules::RuleDetail) -> Self {
        Self {
            rule: detail.row.into(),
            rego: detail.rego,
            form: detail.form.into(),
        }
    }
}

#[ComplexObject]
impl RuleDetailGql {
    /// One of the rule's texts by its number; null when it is no longer kept.
    /// The newest `keptRevisions` of `ruleSchema` are.
    async fn revision(&self, ctx: &Context<'_>, number: u32) -> Result<Option<RuleRevisionGql>> {
        let store = service(ctx)?.store().clone();
        let id = RuleId(self.rule.id);
        let source = spawn_blocking_with(
            move || match store.source(id, Revision(number)) {
                Ok(source) => Ok(Some(source)),
                Err(RulesStoreError::NotFound) => Ok(None),
                Err(error) => Err(error),
            },
            store_error,
        )
        .await?;
        Ok(source.map(|source| RuleRevisionGql {
            revision: source.revision.0,
            rego: source.rego,
            form: match source.builder_model.as_deref().map(builder::decode) {
                None => StoredForm::None,
                Some(Ok(model)) => StoredForm::Model(model),
                Some(Err(error)) => StoredForm::Unreadable(error),
            }
            .into(),
            created_at: at(source.created_at_ms),
        }))
    }
}

/// A comparison a field takes, and what it is compared to.
#[derive(Clone, Copy, Debug, SimpleObject)]
#[graphql(name = "RuleFieldComparison")]
pub struct RuleFieldComparisonGql {
    pub comparison: RuleComparisonGql,
    pub operand: RuleOperandKindGql,
}

/// A field or fact a condition may read: exactly one of `field` and `fact` is
/// set.
#[derive(Clone, Debug, SimpleObject)]
#[graphql(name = "RuleField")]
pub struct RuleFieldGql {
    pub field: Option<RuleFieldNameGql>,
    pub fact: Option<RuleFactNameGql>,
    pub kind: RuleValueKindGql,
    /// Every text it may hold. Empty when any text will do.
    pub choices: Vec<String>,
    pub comparisons: Vec<RuleFieldComparisonGql>,
}

impl From<SchemaField<Job>> for RuleFieldGql {
    fn from(offered: SchemaField<Job>) -> Self {
        let (field, fact) = named(offered.entry);
        Self {
            field,
            fact,
            kind: offered.kind.into(),
            choices: offered
                .choices
                .iter()
                .map(|choice| (*choice).to_owned())
                .collect(),
            comparisons: offered
                .comparisons
                .iter()
                .map(|(comparison, operand)| RuleFieldComparisonGql {
                    comparison: (*comparison).into(),
                    operand: (*operand).into(),
                })
                .collect(),
        }
    }
}

/// What an output takes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(name = "RuleOutputKind")]
pub enum RuleOutputKindGql {
    /// Nothing: naming it sets it.
    Flag,
    /// A whole number, in `value`.
    Uint,
    /// A text, in `value`.
    Text,
    /// Texts, in `values`.
    TextList,
}

/// An output a rule may set, with its bounds.
#[derive(Clone, Debug, SimpleObject)]
#[graphql(name = "RuleOutputSpec")]
pub struct RuleOutputSpecGql {
    pub name: RuleOutputNameGql,
    pub kind: RuleOutputKindGql,
    /// Whether what it asks for cannot be undone.
    pub destructive: bool,
    /// The largest number.
    pub max: Option<u64>,
    pub max_items: Option<u64>,
    /// The longest text, or item of a list, in bytes.
    pub max_bytes: Option<u64>,
}

impl From<SchemaHead<JobHead>> for RuleOutputSpecGql {
    fn from(head: SchemaHead<JobHead>) -> Self {
        let (kind, max, max_items, max_bytes) = match head.kind {
            HeadKind::Flag => (RuleOutputKindGql::Flag, None, None, None),
            HeadKind::Uint { max } => (RuleOutputKindGql::Uint, Some(max), None, None),
            HeadKind::Text { max_len } => {
                (RuleOutputKindGql::Text, None, None, Some(number(max_len)))
            }
            HeadKind::TextList { max_items, max_len } => (
                RuleOutputKindGql::TextList,
                None,
                Some(number(max_items)),
                Some(number(max_len)),
            ),
        };
        Self {
            name: head.head.into(),
            kind,
            destructive: head.destructive,
            max,
            max_items,
            max_bytes,
        }
    }
}

/// What a form for a rule offers, and the bounds on rules.
#[derive(Clone, Debug, SimpleObject)]
#[graphql(name = "RuleSchema")]
pub struct RuleSchemaGql {
    pub fields: Vec<RuleFieldGql>,
    pub outputs: Vec<RuleOutputSpecGql>,
    pub max_conditions: u64,
    /// The most texts a condition is compared to.
    pub max_set_items: u64,
    /// The longest value of a condition, in bytes.
    pub max_operand_bytes: u64,
    pub max_name_bytes: u64,
    pub max_rules: u64,
    /// The newest texts of a rule that are kept.
    pub kept_revisions: u32,
    /// The most rows of a page of matches or actions.
    pub max_page: u32,
}

impl From<Schema<Job>> for RuleSchemaGql {
    fn from(schema: Schema<Job>) -> Self {
        Self {
            fields: schema.fields.into_iter().map(Into::into).collect(),
            outputs: schema.heads.into_iter().map(Into::into).collect(),
            max_conditions: number(schema.max_conditions),
            max_set_items: number(schema.max_set_items),
            max_operand_bytes: number(schema.max_operand_bytes),
            max_name_bytes: number(MAX_NAME_BYTES),
            max_rules: number(MAX_RULES),
            kept_revisions: KEPT_REVISIONS,
            max_page: MAX_PAGE,
        }
    }
}

/// A rule to start from.
#[derive(Clone, Debug, SimpleObject)]
#[graphql(name = "RuleTemplate")]
pub struct RuleTemplateGql {
    pub id: RuleTemplateIdGql,
    pub model: RuleModelGql,
}

/// A job that matches a rule.
#[derive(Clone, Copy, Debug, SimpleObject)]
#[graphql(name = "RuleCandidate")]
pub struct RuleCandidateGql {
    pub job_id: u64,
    /// The text of the rule it matched.
    pub revision: u32,
    pub state: RuleCandidateStateGql,
    pub first_match_at: Option<DateTime<Utc>>,
    /// When its grace period ends, while it waits.
    pub due_at: Option<DateTime<Utc>>,
}

impl From<Candidate> for RuleCandidateGql {
    fn from(candidate: Candidate) -> Self {
        Self {
            job_id: candidate.job_id.0,
            revision: candidate.revision.0,
            state: candidate.state.into(),
            first_match_at: at(candidate.first_match_ms),
            due_at: candidate.due_ms.and_then(at),
        }
    }
}

/// Jobs that match a rule, by job id.
#[derive(Clone, Debug, SimpleObject)]
#[graphql(name = "RuleCandidatePage")]
pub struct RuleCandidatePageGql {
    pub items: Vec<RuleCandidateGql>,
    /// The `after` of the next page; null when this one is not full.
    pub next_after: Option<u64>,
}

/// One thing a rule did.
#[derive(Clone, Debug, SimpleObject)]
#[graphql(name = "RuleAction")]
pub struct RuleActionGql {
    pub id: u64,
    pub rule_id: u32,
    /// The text of the rule that did it.
    pub revision: u32,
    pub job_id: u64,
    pub kind: RuleActionKindGql,
    /// The tag, or the name of the script.
    pub text: Option<String>,
    /// The limit; 0 takes it away.
    pub bytes_per_second: Option<u64>,
    pub result: RuleActionOutcomeGql,
    pub at: Option<DateTime<Utc>>,
}

impl From<Action> for RuleActionGql {
    fn from(action: Action) -> Self {
        let (text, bytes_per_second) = match action.value {
            ActionValue::None => (None, None),
            ActionValue::Uint(rate) => (None, Some(rate)),
            ActionValue::Text(text) => (Some(text), None),
        };
        Self {
            id: action.id.0,
            rule_id: action.rule_id.0,
            revision: action.revision.0,
            job_id: action.job_id.0,
            kind: action.kind.into(),
            text,
            bytes_per_second,
            result: action.result.into(),
            at: at(action.at_ms),
        }
    }
}

/// What rules did, newest first.
#[derive(Clone, Debug, SimpleObject)]
#[graphql(name = "RuleActionPage")]
pub struct RuleActionPageGql {
    pub items: Vec<RuleActionGql>,
    /// The `before` of the next page; null when this one is not full.
    pub next_before: Option<String>,
}

/// What enabling a rule would be about, to show and then to confirm.
#[derive(Clone, Copy, Debug, SimpleObject)]
#[graphql(name = "RuleEnableCounts")]
pub struct RuleEnableCountsGql {
    pub revision: u32,
    pub matches: u32,
    /// Of those, the private torrents.
    pub private: u32,
    /// Of those, the ones known to be short of their seeding goal.
    pub short_of_goal: u32,
}

impl From<EnableCounts> for RuleEnableCountsGql {
    fn from(counts: EnableCounts) -> Self {
        Self {
            revision: counts.revision.0,
            matches: counts.matches,
            private: counts.private,
            short_of_goal: counts.short_of_goal,
        }
    }
}

/// How a rule judged a job.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(name = "RuleTryOutcome")]
pub enum RuleTryOutcomeGql {
    NoMatch,
    /// It matched; `actions` is what it would do.
    Decided,
    /// It reads facts that are unknown.
    Held,
    Failed,
    NoSuchJob,
    /// The rule did not pass its check.
    Refused,
}

/// One thing a rule would do.
#[derive(Clone, Debug, SimpleObject)]
#[graphql(name = "RuleDecidedAction")]
pub struct RuleDecidedActionGql {
    pub kind: RuleActionKindGql,
    /// The tag, or the name of the script.
    pub text: Option<String>,
    /// The limit; 0 takes it away.
    pub bytes_per_second: Option<u64>,
}

/// A fact a rule reads that is unknown.
#[derive(Clone, Debug, SimpleObject)]
#[graphql(name = "RuleUnknownFact")]
pub struct RuleUnknownFactGql {
    pub name: RuleFactNameGql,
    pub reason: RuleUnknownReasonGql,
}

/// What a rule would do with one job. Nothing is done.
#[derive(Clone, Debug, SimpleObject)]
#[graphql(name = "RuleTryResult")]
pub struct RuleTryResultGql {
    pub outcome: RuleTryOutcomeGql,
    pub actions: Vec<RuleDecidedActionGql>,
    pub unknown_facts: Vec<RuleUnknownFactGql>,
    pub failure: Option<RuleFailureGql>,
    pub refusal: Option<RuleRefusalGql>,
}

impl RuleTryResultGql {
    fn plain(outcome: RuleTryOutcomeGql) -> Self {
        Self {
            outcome,
            actions: Vec::new(),
            unknown_facts: Vec::new(),
            failure: None,
            refusal: None,
        }
    }
}

impl From<RuleRefusalGql> for RuleTryResultGql {
    fn from(refusal: RuleRefusalGql) -> Self {
        Self {
            refusal: Some(refusal),
            ..Self::plain(RuleTryOutcomeGql::Refused)
        }
    }
}

impl From<TryOutcome> for RuleTryResultGql {
    fn from(outcome: TryOutcome) -> Self {
        match outcome {
            TryOutcome::NoMatch => Self::plain(RuleTryOutcomeGql::NoMatch),
            TryOutcome::NoSuchJob => Self::plain(RuleTryOutcomeGql::NoSuchJob),
            TryOutcome::Decided(decision) => Self {
                actions: actions_of(decision),
                ..Self::plain(RuleTryOutcomeGql::Decided)
            },
            TryOutcome::Held(facts) => Self {
                unknown_facts: facts
                    .into_iter()
                    .map(|(name, reason)| RuleUnknownFactGql {
                        name: name.into(),
                        reason: reason.into(),
                    })
                    .collect(),
                ..Self::plain(RuleTryOutcomeGql::Held)
            },
            TryOutcome::Failed(failure) => Self {
                failure: Some(failure.into()),
                ..Self::plain(RuleTryOutcomeGql::Failed)
            },
        }
    }
}

fn actions_of(decision: JobDecision) -> Vec<RuleDecidedActionGql> {
    let action = |kind, text: Option<Arc<str>>, bytes_per_second| RuleDecidedActionGql {
        kind,
        text: text.map(|text| text.as_ref().to_owned()),
        bytes_per_second,
    };
    let limit = |kind, limit: RateLimit| {
        let rate = match limit {
            RateLimit::None => 0,
            RateLimit::BytesPerSecond(rate) => rate.get(),
        };
        action(kind, None, Some(rate))
    };
    let tag = |kind| move |tag| action(kind, Some(tag), None);
    let mut actions: Vec<_> = decision
        .add_tags
        .into_iter()
        .map(tag(RuleActionKindGql::AddTag))
        .collect();
    actions.extend(
        decision
            .remove_tags
            .into_iter()
            .map(tag(RuleActionKindGql::RemoveTag)),
    );
    actions.extend(
        decision
            .upload_limit
            .map(|rate| limit(RuleActionKindGql::SetUploadLimit, rate)),
    );
    actions.extend(
        decision
            .download_limit
            .map(|rate| limit(RuleActionKindGql::SetDownloadLimit, rate)),
    );
    actions.extend(decision.hold.map(|hold| {
        let kind = match hold {
            Hold::Pause => RuleActionKindGql::Pause,
            Hold::Resume => RuleActionKindGql::Resume,
        };
        action(kind, None, None)
    }));
    if decision.stop_seeding {
        actions.push(action(RuleActionKindGql::StopSeeding, None, None));
    }
    actions.extend(
        decision
            .run_script
            .map(|script| action(RuleActionKindGql::RunScript, Some(script), None)),
    );
    if decision.search_cross_seeds {
        actions.push(action(RuleActionKindGql::SearchCrossSeeds, None, None));
    }
    actions
}

#[cfg(test)]
mod tests {
    use async_graphql::{EmptyMutation, EmptySubscription, Object, Request, Schema};

    use super::*;

    struct Quoted;

    #[Object]
    impl Quoted {
        async fn diagnostic(&self) -> RuleDiagnosticGql {
            RuleDiagnosticGql {
                code: RuleDiagnosticCodeGql::Syntax,
                line: Some(3),
                column: None,
                text: "a line of the rule".to_owned(),
            }
        }
    }

    #[tokio::test]
    async fn a_bundle_is_told_what_is_wrong_and_not_the_text() {
        let schema = Schema::new(Quoted, EmptyMutation, EmptySubscription);
        let query = || Request::new("{ diagnostic { code line text } }");
        for (request, text) in [
            (query(), "a line of the rule"),
            (query().data(HideRuleText), ""),
        ] {
            assert_eq!(
                schema
                    .execute(request)
                    .await
                    .data
                    .into_json()
                    .expect("json"),
                serde_json::json!({
                    "diagnostic": { "code": "SYNTAX", "line": 3, "text": text }
                })
            );
        }
    }
}
