// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The rule tables' statements. Every write is one transaction through the
// writer gate, rolled back when it is refused; every read goes to the read
// executor. Lists page in SQL on an index, and a rule's text is read by its
// key alone. Only the deletion of a rule takes more than one transaction, its
// actions first.
//
// Each call blocks its thread on the database: callers on the async runtime
// call it from a blocking task.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::ops::Deref;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use weaver_server_db::persistence::WriteLabel;
use weaver_server_db::persistence::store_fault::ConflictFault;

use weaver_server_db::persistence::StateError;
use weaver_server_db::persistence::connection::Database;
use weaver_server_db::persistence::sql_runtime::{
    SqlArg, SqlConn, SqlRow, SqlRuntime, SqlTx, is_foreign_key_violation, max_rows_for_tx,
};

use crate::model::{
    Action, ActionFilter, ActionId, ActionKind, ActionResult, ActionValue, Candidate,
    CandidateState, Confirmed, DryRunReason, JobId, KEPT_REVISIONS, LoadedSource,
    MAX_BUILDER_MODEL_BYTES, MAX_NAME_BYTES, MAX_PAGE, MAX_REGO_BYTES, MAX_RULES,
    MAX_VALUE_TEXT_BYTES, NewAction, PRUNE_BATCH, Revision, RuleFamily, RuleId, RuleMode, RuleRow,
    RuleSource, RulesStoreError, ScriptRun, StoredColumn, StoredValue,
};

type Settled<T> = Result<T, RulesStoreError>;
type Work<'a, T> = Pin<Box<dyn Future<Output = Settled<T>> + Send + 'a>>;

const RULE_COLUMNS: &str = "id, name, family, mode, dry_run_reason, revision, position, \
     max_actions_per_run, grace_seconds, confirmed_revision, confirmed_count, created_at_ms, \
     updated_at_ms";
const SOURCE_COLUMNS: &str =
    "s.rule_id, s.revision, s.rego, s.source_hash, s.builder_model, s.created_at_ms";
const CANDIDATE_COLUMNS: &str = "rule_id, job_id, revision, state, first_match_ms, due_ms";
const SCRIPT_RUN_COLUMNS: &str = "rule_id, job_id, instance_id";
const ACTION_COLUMNS: &str =
    "id, rule_id, revision, job_id, kind, value_uint, value_text, result, at_ms";

pub(crate) const CANDIDATE_COUNTS_SQL: &str =
    "SELECT rule_id, COUNT(*) AS jobs FROM rule_candidates GROUP BY rule_id ORDER BY rule_id";

// One step into the rule index for each rule, never a walk of the actions.
pub(crate) const LAST_ACTION_TIMES_SQL: &str = "SELECT rule_id, at_ms FROM ( \
         SELECT r.id AS rule_id, \
                (SELECT MAX(a.at_ms) FROM rule_actions a WHERE a.rule_id = r.id) AS at_ms \
           FROM rules r) newest \
     WHERE at_ms IS NOT NULL ORDER BY rule_id";

pub(crate) const PRUNE_ACTIONS_SQL: &str = "DELETE FROM rule_actions WHERE id IN ( \
         SELECT id FROM rule_actions WHERE at_ms < {} ORDER BY at_ms, id LIMIT {})";

// The part of the record that goes before its rule.
pub(crate) const DELETE_RULE_ACTIONS_SQL: &str = "DELETE FROM rule_actions WHERE id IN ( \
         SELECT id FROM rule_actions WHERE rule_id = {} ORDER BY at_ms, id LIMIT {})";

// One step into the revision index for each text old enough to go.
pub(crate) const PRUNE_SOURCES_SQL: &str = "DELETE FROM rule_sources \
     WHERE rule_id = {} AND revision <= {} AND NOT EXISTS ( \
         SELECT 1 FROM rule_actions a \
          WHERE a.rule_id = rule_sources.rule_id AND a.revision = rule_sources.revision)";

// The bound on the rules is held as they are made; the limit here keeps the
// read to it whatever the table holds.
pub(crate) fn rules_sql() -> String {
    format!("SELECT {RULE_COLUMNS} FROM rules ORDER BY position LIMIT {MAX_RULES}")
}

pub(crate) fn loaded_sources_sql() -> String {
    format!(
        "SELECT r.id, r.revision, r.mode, r.position, s.rego FROM rules r \
         JOIN rule_sources s ON s.rule_id = r.id AND s.revision = r.revision \
         WHERE r.mode <> '{}' ORDER BY r.position LIMIT {MAX_RULES}",
        RuleMode::Disabled.as_str()
    )
}

// The state is in the text of the statement, so the planner knows it.
pub(crate) fn due_candidates_sql() -> String {
    format!(
        "SELECT {CANDIDATE_COLUMNS} FROM rule_candidates \
         WHERE state = '{}' AND due_ms <= {{}} \
         ORDER BY due_ms, rule_id, job_id LIMIT {{}}",
        CandidateState::Waiting.as_str()
    )
}

pub(crate) fn actions_page_sql(filter: ActionFilter, continued: bool) -> String {
    let of = match filter {
        ActionFilter::All => None,
        ActionFilter::Rule(_) => Some("rule_id = {}"),
        ActionFilter::Job(_) => Some("job_id = {}"),
    };
    let clauses: Vec<&str> = of
        .into_iter()
        .chain(continued.then_some("(at_ms, id) < ({}, {})"))
        .collect();
    let filter = if clauses.is_empty() {
        String::new()
    } else {
        format!("WHERE {}", clauses.join(" AND "))
    };
    format!(
        "SELECT {ACTION_COLUMNS} FROM rule_actions {filter} \
         ORDER BY at_ms DESC, id DESC LIMIT {{}}"
    )
}

fn unknown(column: StoredColumn, value: StoredValue) -> RulesStoreError {
    RulesStoreError::UnknownStored { column, value }
}

fn code<T>(row: &SqlRow, column: StoredColumn, parse: fn(&str) -> Option<T>) -> Settled<T> {
    let stored = row.text(column.name())?;
    parse(&stored).ok_or_else(|| unknown(column, StoredValue::Code(stored)))
}

fn number<T: TryFrom<i64>>(row: &SqlRow, column: StoredColumn) -> Settled<T> {
    let stored = row.i64(column.name())?;
    T::try_from(stored).map_err(|_| unknown(column, StoredValue::Number(stored)))
}

fn opt_number<T: TryFrom<i64>>(row: &SqlRow, column: StoredColumn) -> Settled<Option<T>> {
    row.opt_i64(column.name())?
        .map(|stored| T::try_from(stored).map_err(|_| unknown(column, StoredValue::Number(stored))))
        .transpose()
}

fn rule_from_row(row: &SqlRow) -> Settled<RuleRow> {
    let reason = StoredColumn::RuleDryRunReason;
    let confirmed = match (
        opt_number(row, StoredColumn::RuleConfirmedRevision)?,
        opt_number(row, StoredColumn::RuleConfirmedCount)?,
    ) {
        (Some(revision), Some(count)) => Some(Confirmed {
            revision: Revision(revision),
            count,
        }),
        (None, None) => None,
        (Some(_), None) => {
            return Err(unknown(
                StoredColumn::RuleConfirmedCount,
                StoredValue::Missing,
            ));
        }
        (None, Some(_)) => {
            return Err(unknown(
                StoredColumn::RuleConfirmedRevision,
                StoredValue::Missing,
            ));
        }
    };
    Ok(RuleRow {
        id: RuleId(number(row, StoredColumn::RuleId)?),
        name: row.text("name")?,
        family: code(row, StoredColumn::RuleFamily, RuleFamily::parse)?,
        mode: code(row, StoredColumn::RuleMode, RuleMode::parse)?,
        dry_run_reason: row
            .opt_text(reason.name())?
            .map(|stored| {
                DryRunReason::parse(&stored)
                    .ok_or_else(|| unknown(reason, StoredValue::Code(stored)))
            })
            .transpose()?,
        revision: Revision(number(row, StoredColumn::RuleRevision)?),
        position: number(row, StoredColumn::RulePosition)?,
        max_actions_per_run: number(row, StoredColumn::RuleMaxActions)?,
        grace_seconds: number(row, StoredColumn::RuleGraceSeconds)?,
        confirmed,
        created_at_ms: row.i64("created_at_ms")?,
        updated_at_ms: row.i64("updated_at_ms")?,
    })
}

fn source_from_row(id: RuleId, row: &SqlRow) -> Settled<RuleSource> {
    let hash = StoredColumn::SourceHash;
    let stored = row.bytes(hash.name())?;
    Ok(RuleSource {
        rule_id: id,
        revision: Revision(number(row, StoredColumn::SourceRevision)?),
        rego: row.text("rego")?,
        source_hash: <[u8; 32]>::try_from(stored.as_slice())
            .map_err(|_| unknown(hash, StoredValue::Length(stored.len())))?,
        builder_model: row.opt_bytes("builder_model")?,
        created_at_ms: row.i64("created_at_ms")?,
    })
}

fn loaded_from_row(row: &SqlRow) -> Settled<LoadedSource> {
    Ok(LoadedSource {
        rule_id: RuleId(number(row, StoredColumn::RuleId)?),
        revision: Revision(number(row, StoredColumn::RuleRevision)?),
        mode: code(row, StoredColumn::RuleMode, RuleMode::parse)?,
        position: number(row, StoredColumn::RulePosition)?,
        rego: row.text("rego")?,
    })
}

fn candidate_from_row(row: &SqlRow) -> Settled<Candidate> {
    Ok(Candidate {
        rule_id: RuleId(number(row, StoredColumn::CandidateRuleId)?),
        job_id: JobId(number(row, StoredColumn::CandidateJobId)?),
        revision: Revision(number(row, StoredColumn::CandidateRevision)?),
        state: code(row, StoredColumn::CandidateState, CandidateState::parse)?,
        first_match_ms: row.i64("first_match_ms")?,
        due_ms: row.opt_i64("due_ms")?,
    })
}

fn script_run_from_row(row: &SqlRow) -> Settled<ScriptRun> {
    Ok(ScriptRun {
        job: JobId(number(row, StoredColumn::ScriptRunJobId)?),
        rule: RuleId(number(row, StoredColumn::ScriptRunRuleId)?),
        instance_id: row.text("instance_id")?.into(),
    })
}

fn script_run_args(run: &ScriptRun) -> Settled<[SqlArg; 3]> {
    Ok([
        int(run.rule.0),
        SqlArg::I64(stored(StoredColumn::ScriptRunJobId, run.job.0)?),
        SqlArg::Text(run.instance_id.as_ref().to_owned()),
    ])
}

fn action_from_row(row: &SqlRow) -> Settled<Action> {
    let kind = code(row, StoredColumn::ActionKind, ActionKind::parse)?;
    let value = match kind {
        ActionKind::AddTag | ActionKind::RemoveTag | ActionKind::RunScript => {
            let column = StoredColumn::ActionValueText;
            ActionValue::Text(
                row.opt_text(column.name())?
                    .ok_or_else(|| unknown(column, StoredValue::Missing))?,
            )
        }
        ActionKind::SetUploadLimit | ActionKind::SetDownloadLimit => {
            let column = StoredColumn::ActionValueUint;
            ActionValue::Uint(
                opt_number(row, column)?.ok_or_else(|| unknown(column, StoredValue::Missing))?,
            )
        }
        ActionKind::Pause
        | ActionKind::Resume
        | ActionKind::StopSeeding
        | ActionKind::SearchCrossSeeds => ActionValue::None,
    };
    Ok(Action {
        id: ActionId(number(row, StoredColumn::ActionId)?),
        rule_id: RuleId(number(row, StoredColumn::ActionRuleId)?),
        revision: Revision(number(row, StoredColumn::ActionRevision)?),
        job_id: JobId(number(row, StoredColumn::ActionJobId)?),
        kind,
        value,
        result: code(row, StoredColumn::ActionResult, ActionResult::parse)?,
        at_ms: row.i64("at_ms")?,
    })
}

fn stored(column: StoredColumn, value: u64) -> Settled<i64> {
    i64::try_from(value).map_err(|_| RulesStoreError::NumberTooLarge { column, value })
}

fn int(value: u32) -> SqlArg {
    SqlArg::I64(i64::from(value))
}

// One engine stores no text with a NUL byte, so neither is given any.
fn check_nul(column: StoredColumn, text: &str) -> Settled<()> {
    if text.contains('\0') {
        return Err(RulesStoreError::NulByte { column });
    }
    Ok(())
}

// The name as it is stored: trimmed.
fn checked_name(name: &str) -> Settled<String> {
    check_nul(StoredColumn::RuleName, name)?;
    let name = name.trim();
    if name.is_empty() || name.len() > MAX_NAME_BYTES || name.chars().any(char::is_control) {
        return Err(RulesStoreError::NameInvalid);
    }
    Ok(name.to_owned())
}

fn check_source(rego: &str, builder_model: Option<&[u8]>) -> Settled<()> {
    if rego.len() > MAX_REGO_BYTES {
        return Err(RulesStoreError::RegoTooLarge {
            size: rego.len(),
            limit: MAX_REGO_BYTES,
        });
    }
    check_nul(StoredColumn::SourceRego, rego)?;
    match builder_model {
        Some(model) if model.len() > MAX_BUILDER_MODEL_BYTES => {
            Err(RulesStoreError::BuilderModelTooLarge {
                size: model.len(),
                limit: MAX_BUILDER_MODEL_BYTES,
            })
        }
        Some(_) | None => Ok(()),
    }
}

// A reason goes with a dry run alone, a confirmation with an enabled rule
// alone.
fn check_mode(
    mode: RuleMode,
    reason: Option<DryRunReason>,
    confirmed: Option<Confirmed>,
) -> Settled<()> {
    let goes = match mode {
        RuleMode::Disabled => reason.is_none() && confirmed.is_none(),
        RuleMode::DryRun => confirmed.is_none(),
        RuleMode::Enabled => reason.is_none(),
    };
    if goes {
        Ok(())
    } else {
        Err(RulesStoreError::ModeMismatch { mode })
    }
}

fn check_due(candidate: &Candidate) -> Settled<()> {
    let goes = match candidate.state {
        CandidateState::Waiting => candidate.due_ms.is_some(),
        CandidateState::Matched | CandidateState::Acted => candidate.due_ms.is_none(),
    };
    if goes {
        Ok(())
    } else {
        Err(RulesStoreError::DueMismatch {
            state: candidate.state,
        })
    }
}

// The number and the text an action is stored with, one or neither as its
// kind takes.
fn value_args(kind: ActionKind, value: &ActionValue) -> Settled<(SqlArg, SqlArg)> {
    let mismatch = Err(RulesStoreError::ValueMismatch { kind });
    match kind {
        ActionKind::AddTag | ActionKind::RemoveTag | ActionKind::RunScript => match value {
            ActionValue::Text(text) if text.len() > MAX_VALUE_TEXT_BYTES => {
                Err(RulesStoreError::ValueTextTooLong)
            }
            ActionValue::Text(text) => {
                check_nul(StoredColumn::ActionValueText, text)?;
                Ok((SqlArg::OptI64(None), SqlArg::OptText(Some(text.clone()))))
            }
            ActionValue::None | ActionValue::Uint(_) => mismatch,
        },
        ActionKind::SetUploadLimit | ActionKind::SetDownloadLimit => match value {
            ActionValue::Uint(number) => Ok((
                SqlArg::OptI64(Some(stored(StoredColumn::ActionValueUint, *number)?)),
                SqlArg::OptText(None),
            )),
            ActionValue::None | ActionValue::Text(_) => mismatch,
        },
        ActionKind::Pause
        | ActionKind::Resume
        | ActionKind::StopSeeding
        | ActionKind::SearchCrossSeeds => match value {
            ActionValue::None => Ok((SqlArg::OptI64(None), SqlArg::OptText(None))),
            ActionValue::Uint(_) | ActionValue::Text(_) => mismatch,
        },
    }
}

fn page_limit(limit: u32) -> Settled<SqlArg> {
    if limit > MAX_PAGE {
        return Err(RulesStoreError::PageTooLarge);
    }
    Ok(int(limit))
}

// The ids as stored, each once, in order.
fn stored_jobs(jobs: &[JobId]) -> Settled<Vec<i64>> {
    let mut ids = jobs
        .iter()
        .map(|job| stored(StoredColumn::CandidateJobId, job.0))
        .collect::<Settled<Vec<_>>>()?;
    ids.sort_unstable();
    ids.dedup();
    Ok(ids)
}

// `count` rows of `binds` binds each, for a `VALUES` list.
fn value_rows(count: usize, binds: usize) -> String {
    let row = format!("({})", vec!["{}"; binds].join(", "));
    vec![row; count].join(", ")
}

// A row that names a rule deleted meanwhile is refused by its foreign key.
// Taken after the transaction rolled back, so none of its rows stay.
fn rule_gone(error: RulesStoreError) -> RulesStoreError {
    match error {
        RulesStoreError::State(error) if is_foreign_key_violation(&error) => {
            RulesStoreError::NotFound
        }
        error => error,
    }
}

// Changes to the rules are made one at a time: SQLite has one writer, and
// Postgres holds other changes off the table until this one ends. Reads go on.
async fn lock_rules_tx(tx: &mut SqlTx<'_>) -> Settled<()> {
    match tx {
        SqlTx::Sqlite(_) => {}
        SqlTx::Postgres(_) => {
            tx.execute("LOCK TABLE rules IN SHARE ROW EXCLUSIVE MODE", &[])
                .await?;
        }
    }
    Ok(())
}

// Keeps the revisions in force as they are until this transaction ends. Any
// number of transactions may hold them at once; on Postgres each holds off
// `lock_rules_tx`, and SQLite has one writer.
async fn hold_revisions_tx(tx: &mut SqlTx<'_>) -> Settled<()> {
    match tx {
        SqlTx::Sqlite(_) => {}
        SqlTx::Postgres(_) => {
            tx.execute("LOCK TABLE rules IN ROW EXCLUSIVE MODE", &[])
                .await?;
        }
    }
    Ok(())
}

// The revision in force of each of `rules`, all of which must exist.
async fn revisions_tx(
    tx: &mut SqlTx<'_>,
    rules: &BTreeSet<RuleId>,
) -> Settled<BTreeMap<RuleId, Revision>> {
    let in_force = known_revisions_tx(tx, rules).await?;
    if in_force.len() == rules.len() {
        Ok(in_force)
    } else {
        Err(RulesStoreError::NotFound)
    }
}

// The revision in force of those of `rules` there are.
async fn known_revisions_tx(
    tx: &mut SqlTx<'_>,
    rules: &BTreeSet<RuleId>,
) -> Settled<BTreeMap<RuleId, Revision>> {
    let placeholders = vec!["{}"; rules.len()].join(", ");
    let args: Vec<SqlArg> = rules.iter().map(|rule| int(rule.0)).collect();
    tx.fetch_all(
        &format!("SELECT id, revision FROM rules WHERE id IN ({placeholders})"),
        &args,
    )
    .await?
    .iter()
    .map(|row| {
        Ok((
            RuleId(number(row, StoredColumn::RuleId)?),
            Revision(number(row, StoredColumn::RuleRevision)?),
        ))
    })
    .collect()
}

// The matches to write, and the rules they are of.
struct Matches {
    rules: BTreeSet<RuleId>,
    rows: BTreeMap<(RuleId, i64, Revision), Candidate>,
}

impl Matches {
    // One statement may touch a row only once. A rule has one revision in
    // force, so with the rest left out no job is there twice for a rule. A
    // match given twice counts as recorded once and then again.
    fn of(candidates: &[Candidate]) -> Settled<Self> {
        let mut rows: BTreeMap<(RuleId, i64, Revision), Candidate> = BTreeMap::new();
        for candidate in candidates {
            check_due(candidate)?;
            let job = stored(StoredColumn::CandidateJobId, candidate.job_id.0)?;
            rows.entry((candidate.rule_id, job, candidate.revision))
                .and_modify(|row| {
                    *row = Candidate {
                        first_match_ms: row.first_match_ms,
                        ..candidate.clone()
                    };
                })
                .or_insert_with(|| candidate.clone());
        }
        let rules: BTreeSet<RuleId> = rows.keys().map(|(rule, _, _)| *rule).collect();
        // More than there can be: one of them does not exist.
        if rules.len() > MAX_RULES {
            return Err(RulesStoreError::NotFound);
        }
        Ok(Self { rules, rows })
    }

    // Writes those of a revision `in_force`. Which they are, by rule and job.
    async fn put_tx(
        &self,
        tx: &mut SqlTx<'_>,
        in_force: &BTreeMap<RuleId, Revision>,
    ) -> Settled<BTreeSet<(RuleId, i64)>> {
        let rows: Vec<(i64, &Candidate)> = self
            .rows
            .iter()
            .filter(|((rule, _, revision), _)| in_force.get(rule) == Some(revision))
            .map(|((_, job, _), row)| (*job, row))
            .collect();
        for chunk in rows.chunks(max_rows_for_tx(tx, 6)) {
            let mut args = Vec::with_capacity(chunk.len() * 6);
            for (job, row) in chunk {
                args.extend([
                    int(row.rule_id.0),
                    SqlArg::I64(*job),
                    int(row.revision.0),
                    SqlArg::Text(row.state.as_str().to_owned()),
                    SqlArg::I64(row.first_match_ms),
                    SqlArg::OptI64(row.due_ms),
                ]);
            }
            tx.execute(
                &format!(
                    "INSERT INTO rule_candidates ({CANDIDATE_COLUMNS}) VALUES {} \
                     ON CONFLICT(rule_id, job_id) DO UPDATE SET \
                     revision = excluded.revision, state = excluded.state, \
                     due_ms = excluded.due_ms",
                    value_rows(chunk.len(), 6)
                ),
                &args,
            )
            .await?;
        }
        Ok(rows.iter().map(|(job, row)| (row.rule_id, *job)).collect())
    }
}

// Puts every enabled rule a restore brought back to a dry run. Its matches are
// not restored, so enabled it would act again on each job that matches. Run in
// the restore's transaction.
pub async fn stop_restored_rules(conn: &mut SqlConn<'_>) -> Result<(), StateError> {
    conn.execute(
        "UPDATE rules SET mode = {}, dry_run_reason = {}, confirmed_revision = NULL, \
         confirmed_count = NULL WHERE mode = {}",
        &[
            SqlArg::Text(RuleMode::DryRun.as_str().to_owned()),
            SqlArg::Text(DryRunReason::Restored.as_str().to_owned()),
            SqlArg::Text(RuleMode::Enabled.as_str().to_owned()),
        ],
    )
    .await?;
    Ok(())
}

async fn rule_tx(tx: &mut SqlTx<'_>, id: RuleId) -> Settled<RuleRow> {
    let row = tx
        .fetch_optional(
            &format!("SELECT {RULE_COLUMNS} FROM rules WHERE id = {{}}"),
            &[int(id.0)],
        )
        .await?
        .ok_or(RulesStoreError::NotFound)?;
    rule_from_row(&row)
}

// Refuses `name` when a rule other than `but` has it.
async fn check_name_free_tx(tx: &mut SqlTx<'_>, name: &str, but: Option<RuleId>) -> Settled<()> {
    let holder = tx
        .fetch_optional(
            "SELECT id FROM rules WHERE name = {}",
            &[SqlArg::Text(name.to_owned())],
        )
        .await?
        .map(|row| number(&row, StoredColumn::RuleId))
        .transpose()?
        .map(RuleId);
    if holder.is_some() && holder != but {
        return Err(RulesStoreError::NameTaken);
    }
    Ok(())
}

async fn insert_source_tx(tx: &mut SqlTx<'_>, source: &RuleSource) -> Settled<()> {
    tx.execute(
        "INSERT INTO rule_sources (rule_id, revision, rego, source_hash, builder_model, \
         created_at_ms) VALUES ({}, {}, {}, {}, {}, {})",
        &[
            int(source.rule_id.0),
            int(source.revision.0),
            SqlArg::Text(source.rego.clone()),
            SqlArg::Bytes(source.source_hash.to_vec()),
            SqlArg::OptBytes(source.builder_model.clone()),
            SqlArg::I64(source.created_at_ms),
        ],
    )
    .await?;
    Ok(())
}

// Writes the columns of `rule` a save or a change of mode sets.
async fn update_rule_tx(tx: &mut SqlTx<'_>, rule: &RuleRow) -> Settled<()> {
    tx.execute(
        "UPDATE rules SET mode = {}, dry_run_reason = {}, revision = {}, \
         confirmed_revision = {}, confirmed_count = {}, updated_at_ms = {} WHERE id = {}",
        &[
            SqlArg::Text(rule.mode.as_str().to_owned()),
            SqlArg::OptText(rule.dry_run_reason.map(|reason| reason.as_str().to_owned())),
            int(rule.revision.0),
            SqlArg::OptI64(
                rule.confirmed
                    .map(|confirmed| i64::from(confirmed.revision.0)),
            ),
            SqlArg::OptI64(rule.confirmed.map(|confirmed| i64::from(confirmed.count))),
            SqlArg::I64(rule.updated_at_ms),
            int(rule.id.0),
        ],
    )
    .await?;
    Ok(())
}

// The rule tables of one database, and counts of the write transactions and
// read statements made through this handle and its clones.
#[derive(Clone)]
pub struct RulesStore<D> {
    db: D,
    writes: Arc<AtomicU64>,
    reads: Arc<AtomicU64>,
}

impl<D> RulesStore<D>
where
    D: Deref<Target = Database> + Clone + Send + Sync + 'static,
{
    pub fn new(db: D) -> Self {
        Self {
            db,
            writes: Arc::default(),
            reads: Arc::default(),
        }
    }

    pub fn database(&self) -> &D {
        &self.db
    }

    // Write transactions committed so far.
    pub fn writes(&self) -> u64 {
        self.writes.load(Ordering::Relaxed)
    }

    // Read statements made so far.
    pub fn reads(&self) -> u64 {
        self.reads.load(Ordering::Relaxed)
    }

    // Run `op` in one write transaction, rolled back when `op` refuses.
    #[track_caller]
    fn write<T, F>(&self, label: WriteLabel, op: F) -> Settled<T>
    where
        T: Send + 'static,
        F: for<'tx, 'db> Fn(&'tx mut SqlTx<'db>) -> Work<'tx, T> + Send + Sync + 'static,
    {
        let datastore = self.db.datastore();
        // A transaction rolls back on a database error alone, so a refusal is
        // kept here and taken in place of the error that stands for it. Only
        // the last attempt's counts.
        let refusal = Arc::new(Mutex::new(None));
        let kept = Arc::clone(&refusal);
        let done = self.db.run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, label, |tx| {
                let work = op(tx);
                let kept = Arc::clone(&kept);
                Box::pin(async move {
                    let (settled, refused) = match work.await {
                        Ok(done) => (Ok(done), None),
                        Err(RulesStoreError::State(error)) => (Err(error), None),
                        Err(refused) => (
                            Err(StateError::from(ConflictFault::WriteRefused)),
                            Some(refused),
                        ),
                    };
                    *kept.lock().unwrap_or_else(PoisonError::into_inner) = refused;
                    settled
                })
            })
            .await
        });
        match done {
            Ok(done) => {
                self.writes.fetch_add(1, Ordering::Relaxed);
                Ok(done)
            }
            Err(error) => Err(refusal
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take()
                .unwrap_or(RulesStoreError::State(error))),
        }
    }

    // Run one read statement, counted, each row taken by `take`.
    #[track_caller]
    fn read<T: Send + 'static>(
        &self,
        sql: String,
        args: Vec<SqlArg>,
        take: impl Fn(&SqlRow) -> Settled<T> + Send + 'static,
    ) -> Settled<Vec<T>> {
        self.reads.fetch_add(1, Ordering::Relaxed);
        let datastore = self.db.datastore();
        self.db.run_sql_blocking_read(async move {
            let rows = SqlRuntime::fetch_all(datastore.read_exec(), &sql, &args).await?;
            Ok(rows.iter().map(take).collect())
        })?
    }

    // Make a rule at revision 1, after the last one, that only records what
    // it matches.
    #[expect(
        clippy::too_many_arguments,
        reason = "each is one column the operator sets"
    )]
    pub fn create_rule(
        &self,
        name: &str,
        family: RuleFamily,
        rego: String,
        source_hash: [u8; 32],
        builder_model: Option<Vec<u8>>,
        max_actions_per_run: u32,
        grace_seconds: u32,
        now_ms: i64,
    ) -> Settled<RuleRow> {
        let name = checked_name(name)?;
        check_source(&rego, builder_model.as_deref())?;
        // The id and the position are given as it is written.
        let rule = RuleRow {
            id: RuleId(0),
            name,
            family,
            mode: RuleMode::DryRun,
            dry_run_reason: None,
            revision: Revision(1),
            position: 0,
            max_actions_per_run,
            grace_seconds,
            confirmed: None,
            created_at_ms: now_ms,
            updated_at_ms: now_ms,
        };
        let source = RuleSource {
            rule_id: rule.id,
            revision: rule.revision,
            rego,
            source_hash,
            builder_model,
            created_at_ms: now_ms,
        };
        let new = Arc::new((rule, source));
        self.write(WriteLabel::RulesCreate, move |tx| {
            let new = Arc::clone(&new);
            Box::pin(async move {
                let (mut rule, mut source) = (new.0.clone(), new.1.clone());
                lock_rules_tx(tx).await?;
                let count = tx
                    .fetch_optional("SELECT COUNT(*) AS position FROM rules", &[])
                    .await?
                    .map(|row| number(&row, StoredColumn::RulePosition))
                    .transpose()?
                    .unwrap_or(0);
                if count as usize >= MAX_RULES {
                    return Err(RulesStoreError::TooManyRules);
                }
                check_name_free_tx(tx, &rule.name, None).await?;
                // Positions are dense from 0, so the count is the next one.
                rule.position = count;
                let row = tx
                    .fetch_optional(
                        "INSERT INTO rules (name, family, mode, revision, position, \
                         max_actions_per_run, grace_seconds, created_at_ms, updated_at_ms) \
                         VALUES ({}, {}, {}, {}, {}, {}, {}, {}, {}) RETURNING id",
                        &[
                            SqlArg::Text(rule.name.clone()),
                            SqlArg::Text(rule.family.as_str().to_owned()),
                            SqlArg::Text(rule.mode.as_str().to_owned()),
                            int(rule.revision.0),
                            int(rule.position),
                            int(rule.max_actions_per_run),
                            int(rule.grace_seconds),
                            SqlArg::I64(rule.created_at_ms),
                            SqlArg::I64(rule.updated_at_ms),
                        ],
                    )
                    .await?
                    .ok_or(RulesStoreError::NotFound)?;
                rule.id = RuleId(number(&row, StoredColumn::RuleId)?);
                source.rule_id = rule.id;
                insert_source_tx(tx, &source).await?;
                Ok(rule)
            })
        })
    }

    // Save new text for a rule still at revision `expected`. What matched the
    // old text, and the count confirmed for it, go. With `back_to_dry_run` an
    // enabled rule only records again.
    #[expect(
        clippy::too_many_arguments,
        reason = "the text's three parts are stored as given"
    )]
    pub fn save_revision(
        &self,
        id: RuleId,
        expected: Revision,
        rego: String,
        source_hash: [u8; 32],
        builder_model: Option<Vec<u8>>,
        back_to_dry_run: bool,
        now_ms: i64,
    ) -> Settled<RuleRow> {
        check_source(&rego, builder_model.as_deref())?;
        let revision = Revision(
            expected
                .0
                .checked_add(1)
                .ok_or(RulesStoreError::RevisionsExhausted)?,
        );
        let source = Arc::new(RuleSource {
            rule_id: id,
            revision,
            rego,
            source_hash,
            builder_model,
            created_at_ms: now_ms,
        });
        self.write(WriteLabel::RulesSaveRevision, move |tx| {
            let source = Arc::clone(&source);
            Box::pin(async move {
                lock_rules_tx(tx).await?;
                let mut rule = rule_tx(tx, id).await?;
                if rule.revision != expected {
                    return Err(RulesStoreError::RevisionConflict {
                        expected,
                        found: rule.revision,
                    });
                }
                rule.revision = revision;
                rule.confirmed = None;
                rule.updated_at_ms = now_ms;
                if back_to_dry_run && rule.mode == RuleMode::Enabled {
                    rule.mode = RuleMode::DryRun;
                    rule.dry_run_reason = Some(DryRunReason::Edited);
                }
                insert_source_tx(tx, &source).await?;
                update_rule_tx(tx, &rule).await?;
                tx.execute(
                    "DELETE FROM rule_candidates WHERE rule_id = {}",
                    &[int(id.0)],
                )
                .await?;
                tx.execute(
                    PRUNE_SOURCES_SQL,
                    &[int(id.0), int(revision.0.saturating_sub(KEPT_REVISIONS))],
                )
                .await?;
                Ok(rule)
            })
        })
    }

    pub fn rename_rule(&self, id: RuleId, name: &str, now_ms: i64) -> Settled<RuleRow> {
        let name = checked_name(name)?;
        self.write(WriteLabel::RulesRename, move |tx| {
            let name = name.clone();
            Box::pin(async move {
                lock_rules_tx(tx).await?;
                let mut rule = rule_tx(tx, id).await?;
                check_name_free_tx(tx, &name, Some(id)).await?;
                tx.execute(
                    "UPDATE rules SET name = {}, updated_at_ms = {} WHERE id = {}",
                    &[SqlArg::Text(name.clone()), SqlArg::I64(now_ms), int(id.0)],
                )
                .await?;
                rule.name = name;
                rule.updated_at_ms = now_ms;
                Ok(rule)
            })
        })
    }

    pub fn set_limits(
        &self,
        id: RuleId,
        max_actions_per_run: u32,
        grace_seconds: u32,
        now_ms: i64,
    ) -> Settled<RuleRow> {
        self.write(WriteLabel::RulesSetLimits, move |tx| {
            Box::pin(async move {
                lock_rules_tx(tx).await?;
                let mut rule = rule_tx(tx, id).await?;
                tx.execute(
                    "UPDATE rules SET max_actions_per_run = {}, grace_seconds = {}, \
                     updated_at_ms = {} WHERE id = {}",
                    &[
                        int(max_actions_per_run),
                        int(grace_seconds),
                        SqlArg::I64(now_ms),
                        int(id.0),
                    ],
                )
                .await?;
                rule.max_actions_per_run = max_actions_per_run;
                rule.grace_seconds = grace_seconds;
                rule.updated_at_ms = now_ms;
                Ok(rule)
            })
        })
    }

    // Set a rule's mode, with why it is a dry run or what was confirmed as it
    // was enabled, which must be of its revision in force. A rule that no
    // longer applies its outputs drops its waits.
    pub fn set_mode(
        &self,
        id: RuleId,
        mode: RuleMode,
        reason: Option<DryRunReason>,
        confirmed: Option<Confirmed>,
        now_ms: i64,
    ) -> Settled<RuleRow> {
        check_mode(mode, reason, confirmed)?;
        self.write(WriteLabel::RulesSetMode, move |tx| {
            Box::pin(async move {
                lock_rules_tx(tx).await?;
                let mut rule = rule_tx(tx, id).await?;
                if let Some(confirmed) = confirmed
                    && confirmed.revision != rule.revision
                {
                    return Err(RulesStoreError::RevisionConflict {
                        expected: confirmed.revision,
                        found: rule.revision,
                    });
                }
                let drops_waits = match mode {
                    RuleMode::Disabled => true,
                    RuleMode::DryRun => rule.mode == RuleMode::Enabled,
                    RuleMode::Enabled => false,
                };
                rule.mode = mode;
                rule.dry_run_reason = reason;
                rule.confirmed = confirmed;
                rule.updated_at_ms = now_ms;
                update_rule_tx(tx, &rule).await?;
                if drops_waits {
                    tx.execute(
                        "DELETE FROM rule_candidates WHERE rule_id = {} AND state = {}",
                        &[
                            int(id.0),
                            SqlArg::Text(CandidateState::Waiting.as_str().to_owned()),
                        ],
                    )
                    .await?;
                }
                Ok(rule)
            })
        })
    }

    // Put a rule at `to_position`, the rules between moving over by one. A
    // position is unique at every row changed, so those that move first go
    // below 0, each to `-position - 1`, then to where they belong.
    pub fn move_rule(&self, id: RuleId, to_position: u32) -> Settled<()> {
        self.write(WriteLabel::RulesMove, move |tx| {
            Box::pin(async move {
                lock_rules_tx(tx).await?;
                let from = rule_tx(tx, id).await?.position;
                let last = tx
                    .fetch_optional(
                        "SELECT position FROM rules ORDER BY position DESC LIMIT 1",
                        &[],
                    )
                    .await?
                    .ok_or(RulesStoreError::NotFound)?;
                if to_position > number(&last, StoredColumn::RulePosition)? {
                    return Err(RulesStoreError::PositionOutOfRange);
                }
                if to_position == from {
                    return Ok(());
                }
                let by = if to_position < from { 1 } else { -1 };
                tx.execute(
                    "UPDATE rules SET position = -position - 1 \
                     WHERE position >= {} AND position <= {}",
                    &[int(from.min(to_position)), int(from.max(to_position))],
                )
                .await?;
                tx.execute(
                    "UPDATE rules SET position = \
                     CASE WHEN id = {} THEN {} ELSE -position - 1 + {} END WHERE position < 0",
                    &[int(id.0), int(to_position), SqlArg::I64(by)],
                )
                .await?;
                Ok(())
            })
        })
    }

    // Delete a rule. Its actions go first, a batch at a time, for there may be
    // any number. Its text, its matches and an action recorded meanwhile go
    // with its row, and the rules after it move up by one, below 0 first as in
    // `move_rule`. Stopped between, the rule stays, with less of its record.
    pub fn delete_rule(&self, id: RuleId) -> Settled<()> {
        loop {
            let gone = self.write(WriteLabel::RulesDeleteActions, move |tx| {
                Box::pin(async move {
                    Ok(tx
                        .execute(DELETE_RULE_ACTIONS_SQL, &[int(id.0), int(PRUNE_BATCH)])
                        .await?)
                })
            })?;
            if gone < u64::from(PRUNE_BATCH) {
                break;
            }
        }
        self.write(WriteLabel::RulesDelete, move |tx| {
            Box::pin(async move {
                lock_rules_tx(tx).await?;
                let position = rule_tx(tx, id).await?.position;
                tx.execute("DELETE FROM rules WHERE id = {}", &[int(id.0)])
                    .await?;
                tx.execute(
                    "UPDATE rules SET position = -position WHERE position > {}",
                    &[int(position)],
                )
                .await?;
                tx.execute(
                    "UPDATE rules SET position = -position - 1 WHERE position < 0",
                    &[],
                )
                .await?;
                Ok(())
            })
        })
    }

    pub fn rule(&self, id: RuleId) -> Settled<RuleRow> {
        self.read(
            format!("SELECT {RULE_COLUMNS} FROM rules WHERE id = {{}}"),
            vec![int(id.0)],
            rule_from_row,
        )?
        .pop()
        .ok_or(RulesStoreError::NotFound)
    }

    // Every rule, in order, without its text.
    pub fn rules(&self) -> Settled<Vec<RuleRow>> {
        self.read(rules_sql(), Vec::new(), rule_from_row)
    }

    pub fn source(&self, id: RuleId, revision: Revision) -> Settled<RuleSource> {
        self.read(
            format!(
                "SELECT {SOURCE_COLUMNS} FROM rule_sources s \
                 WHERE s.rule_id = {{}} AND s.revision = {{}}"
            ),
            vec![int(id.0), int(revision.0)],
            move |row| source_from_row(id, row),
        )?
        .pop()
        .ok_or(RulesStoreError::NotFound)
    }

    // The text of a rule's revision in force.
    pub fn current_source(&self, id: RuleId) -> Settled<RuleSource> {
        self.read(
            format!(
                "SELECT {SOURCE_COLUMNS} FROM rules r \
                 JOIN rule_sources s ON s.rule_id = r.id AND s.revision = r.revision \
                 WHERE r.id = {{}}"
            ),
            vec![int(id.0)],
            move |row| source_from_row(id, row),
        )?
        .pop()
        .ok_or(RulesStoreError::NotFound)
    }

    // The text in force of every rule that is not disabled, in order.
    pub fn loaded_sources(&self) -> Settled<Vec<LoadedSource>> {
        self.read(loaded_sources_sql(), Vec::new(), loaded_from_row)
    }

    // Record matches. One already recorded takes the new state and due time,
    // and keeps when it first matched. Those of a revision no longer in force
    // are left out: the save that replaced it dropped its matches. A match
    // given twice counts as recorded once and then again. How many were
    // written.
    pub fn put_candidates(&self, candidates: &[Candidate]) -> Settled<u32> {
        let matches = Matches::of(candidates)?;
        if matches.rows.is_empty() {
            return Ok(0);
        }
        let matches = Arc::new(matches);
        self.write(WriteLabel::RulesPutCandidates, move |tx| {
            let matches = Arc::clone(&matches);
            Box::pin(async move {
                hold_revisions_tx(tx).await?;
                let in_force = revisions_tx(tx, &matches.rules).await?;
                let written = matches.put_tx(tx, &in_force).await?;
                Ok(u32::try_from(written.len()).unwrap_or(u32::MAX))
            })
        })
    }

    // Drop the matches of one rule for `jobs`.
    pub fn remove_candidates(&self, rule_id: RuleId, jobs: &[JobId]) -> Settled<()> {
        self.remove_matches(WriteLabel::RulesRemoveCandidates, Some(rule_id), jobs)
    }

    // Drop every rule's matches for `jobs`, which were removed.
    pub fn remove_job_candidates(&self, jobs: &[JobId]) -> Settled<()> {
        self.remove_matches(WriteLabel::RulesRemoveJobCandidates, None, jobs)
    }

    fn remove_matches(
        &self,
        label: WriteLabel,
        rule_id: Option<RuleId>,
        jobs: &[JobId],
    ) -> Settled<()> {
        let jobs = Arc::new(stored_jobs(jobs)?);
        if jobs.is_empty() {
            return Ok(());
        }
        self.write(label, move |tx| {
            let jobs = Arc::clone(&jobs);
            Box::pin(async move {
                // The rule's id shares the binds of a statement with the jobs'.
                for chunk in jobs.chunks(max_rows_for_tx(tx, 1) - 1) {
                    let of_rule = rule_id.map_or("", |_| "rule_id = {} AND ");
                    let placeholders = vec!["{}"; chunk.len()].join(", ");
                    let args: Vec<SqlArg> = rule_id
                        .map(|rule| int(rule.0))
                        .into_iter()
                        .chain(chunk.iter().copied().map(SqlArg::I64))
                        .collect();
                    tx.execute(
                        &format!(
                            "DELETE FROM rule_candidates \
                             WHERE {of_rule}job_id IN ({placeholders})"
                        ),
                        &args,
                    )
                    .await?;
                }
                Ok(())
            })
        })
    }

    // The waits that ended by `now_ms`, those that ended first before others.
    pub fn due_candidates(&self, now_ms: i64, limit: u32) -> Settled<Vec<Candidate>> {
        self.read(
            due_candidates_sql(),
            vec![SqlArg::I64(now_ms), page_limit(limit)?],
            candidate_from_row,
        )
    }

    // A page of a rule's matches by job id, those after `after`.
    pub fn candidates_page(
        &self,
        rule_id: RuleId,
        after: Option<JobId>,
        limit: u32,
    ) -> Settled<Vec<Candidate>> {
        let limit = page_limit(limit)?;
        let mut args = vec![int(rule_id.0)];
        let mut past = "";
        if let Some(after) = after {
            past = "AND job_id > {} ";
            args.push(SqlArg::I64(stored(StoredColumn::CandidateJobId, after.0)?));
        }
        args.push(limit);
        self.read(
            format!(
                "SELECT {CANDIDATE_COLUMNS} FROM rule_candidates \
                 WHERE rule_id = {{}} {past}ORDER BY job_id LIMIT {{}}"
            ),
            args,
            candidate_from_row,
        )
    }

    // How many jobs match each rule; a rule none match is left out.
    pub fn candidate_counts(&self) -> Settled<Vec<(RuleId, u32)>> {
        self.read(CANDIDATE_COUNTS_SQL.to_owned(), Vec::new(), |row| {
            let jobs = row.i64("jobs")?;
            Ok((
                RuleId(number(row, StoredColumn::CandidateRuleId)?),
                u32::try_from(jobs).unwrap_or(u32::MAX),
            ))
        })
    }

    // The rules a job matches: at most one row for each rule.
    pub fn candidates_of_job(&self, job_id: JobId) -> Settled<Vec<Candidate>> {
        self.read(
            format!(
                "SELECT {CANDIDATE_COLUMNS} FROM rule_candidates \
                 WHERE job_id = {{}} ORDER BY rule_id LIMIT {MAX_RULES}"
            ),
            vec![SqlArg::I64(stored(StoredColumn::CandidateJobId, job_id.0)?)],
            candidate_from_row,
        )
    }

    // Hold `runs` until each begins, after those held already, and record
    // `acted`, the matches they come of, all at once. A run held already keeps
    // its place. Matches of a rule that is gone, or of a revision no longer in
    // force, are left out, and with them the runs they decided. The rules whose
    // runs are held.
    pub fn take_script_runs(
        &self,
        runs: &[ScriptRun],
        acted: &[Candidate],
    ) -> Settled<BTreeSet<RuleId>> {
        let matches = Matches::of(acted)?;
        if matches.rows.is_empty() {
            return Ok(BTreeSet::new());
        }
        let runs = runs
            .iter()
            .map(|run| {
                let job = stored(StoredColumn::ScriptRunJobId, run.job.0)?;
                Ok(((run.rule, job), script_run_args(run)?))
            })
            .collect::<Settled<Vec<_>>>()?;
        let given = Arc::new((runs, matches));
        self.write(WriteLabel::RulesTakeScriptRuns, move |tx| {
            let given = Arc::clone(&given);
            Box::pin(async move {
                let (runs, matches) = &*given;
                hold_revisions_tx(tx).await?;
                let in_force = known_revisions_tx(tx, &matches.rules).await?;
                let written = matches.put_tx(tx, &in_force).await?;
                let runs: Vec<_> = runs
                    .iter()
                    .filter(|(decided, _)| written.contains(decided))
                    .collect();
                for chunk in runs.chunks(max_rows_for_tx(tx, 3)) {
                    let args: Vec<SqlArg> = chunk
                        .iter()
                        .flat_map(|(_, args)| args.iter().cloned())
                        .collect();
                    tx.execute(
                        &format!(
                            "INSERT INTO rule_script_runs ({SCRIPT_RUN_COLUMNS}) VALUES {} \
                             ON CONFLICT(rule_id, job_id, instance_id) DO NOTHING",
                            value_rows(chunk.len(), 3)
                        ),
                        &args,
                    )
                    .await?;
                }
                Ok(runs.iter().map(|((rule, _), _)| *rule).collect())
            })
        })
    }

    // The first `limit` runs held, in the order they were added.
    pub fn script_runs(&self, limit: u32) -> Settled<Vec<ScriptRun>> {
        self.read(
            format!("SELECT {SCRIPT_RUN_COLUMNS} FROM rule_script_runs ORDER BY id LIMIT {{}}"),
            vec![page_limit(limit)?],
            script_run_from_row,
        )
    }

    // Hold `runs` no longer: they begin, or cannot be made.
    pub fn remove_script_runs(&self, runs: &[ScriptRun]) -> Settled<()> {
        if runs.is_empty() {
            return Ok(());
        }
        let rows = runs
            .iter()
            .map(script_run_args)
            .collect::<Settled<Vec<_>>>()?;
        let rows = Arc::new(rows);
        self.write(WriteLabel::RulesRemoveScriptRuns, move |tx| {
            let rows = Arc::clone(&rows);
            Box::pin(async move {
                for chunk in rows.chunks(max_rows_for_tx(tx, 3)) {
                    tx.execute(
                        &format!(
                            "DELETE FROM rule_script_runs \
                             WHERE ({SCRIPT_RUN_COLUMNS}) IN (VALUES {})",
                            value_rows(chunk.len(), 3)
                        ),
                        &chunk.concat(),
                    )
                    .await?;
                }
                Ok(())
            })
        })
    }

    // Add to the record of what was done. How many rows were added.
    pub fn record_actions(&self, actions: &[NewAction]) -> Settled<u32> {
        if actions.is_empty() {
            return Ok(0);
        }
        let rows = actions
            .iter()
            .map(|action| {
                let (value_uint, value_text) = value_args(action.kind, &action.value)?;
                Ok([
                    int(action.rule_id.0),
                    int(action.revision.0),
                    SqlArg::I64(stored(StoredColumn::ActionJobId, action.job_id.0)?),
                    SqlArg::Text(action.kind.as_str().to_owned()),
                    value_uint,
                    value_text,
                    SqlArg::Text(action.result.as_str().to_owned()),
                    SqlArg::I64(action.at_ms),
                ])
            })
            .collect::<Settled<Vec<_>>>()?;
        let rows = Arc::new(rows);
        self.write(WriteLabel::RulesRecordActions, move |tx| {
            let rows = Arc::clone(&rows);
            Box::pin(async move {
                let mut added = 0;
                for chunk in rows.chunks(max_rows_for_tx(tx, 8)) {
                    added += tx
                        .execute(
                            &format!(
                                "INSERT INTO rule_actions (rule_id, revision, job_id, kind, \
                                 value_uint, value_text, result, at_ms) VALUES {}",
                                value_rows(chunk.len(), 8)
                            ),
                            &chunk.concat(),
                        )
                        .await?;
                }
                Ok(u32::try_from(added).unwrap_or(u32::MAX))
            })
        })
        .map_err(rule_gone)
    }

    // A page of actions, newest first: those before the time and id `before`
    // gives, at most `limit`.
    pub fn actions_page(
        &self,
        filter: ActionFilter,
        before: Option<(i64, ActionId)>,
        limit: u32,
    ) -> Settled<Vec<Action>> {
        let limit = page_limit(limit)?;
        let mut args = match filter {
            ActionFilter::All => Vec::new(),
            ActionFilter::Rule(rule) => vec![int(rule.0)],
            ActionFilter::Job(job) => {
                vec![SqlArg::I64(stored(StoredColumn::ActionJobId, job.0)?)]
            }
        };
        if let Some((at_ms, id)) = before {
            args.push(SqlArg::I64(at_ms));
            args.push(SqlArg::I64(stored(StoredColumn::ActionId, id.0)?));
        }
        args.push(limit);
        self.read(
            actions_page_sql(filter, before.is_some()),
            args,
            action_from_row,
        )
    }

    // When each rule last did something; a rule that never did is left out.
    pub fn last_action_times(&self) -> Settled<Vec<(RuleId, i64)>> {
        self.read(LAST_ACTION_TIMES_SQL.to_owned(), Vec::new(), |row| {
            Ok((
                RuleId(number(row, StoredColumn::ActionRuleId)?),
                row.i64("at_ms")?,
            ))
        })
    }

    // Delete the oldest actions from before `before_ms`, at most `limit`. How
    // many went: the caller asks again until fewer than `limit` do.
    pub fn prune_actions(&self, before_ms: i64, limit: u32) -> Settled<u32> {
        self.write(WriteLabel::RulesPruneActions, move |tx| {
            Box::pin(async move {
                let gone = tx
                    .execute(PRUNE_ACTIONS_SQL, &[SqlArg::I64(before_ms), int(limit)])
                    .await?;
                Ok(u32::try_from(gone).unwrap_or(u32::MAX))
            })
        })
    }
}
