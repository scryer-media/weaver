// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use crate::post_processing::database::PostprocDatabase;
use crate::post_processing::events::PostProcessingEventsInvalidateQueueScriptAdmissionInternalQueries;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use weaver_server_db::persistence::WriteLabel;
use weaver_server_settings::categories::queries::CategoriesQueries;

use serde::{Deserialize, Serialize};
use weaver_server_disk::store::{Cause, Disk, Location};

use super::canonical;
use super::directives::Directive;
use super::model::DirectoryKind;
use super::runner::JobExecutionContext;
use weaver_server_db::persistence::StateError;
use weaver_server_db::persistence::error::ScriptStoreFault;
use weaver_server_db::persistence::sql_runtime::{SqlArg, SqlRuntime};
use weaver_server_jobs::jobs::working_dir::DirectoryOwnerFault;

// Applied directives survive process termination independently of runner results.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct JobScriptEffects {
    pub parameters: BTreeMap<String, String>,
    pub directory: Option<PathBuf>,
    pub final_directory: Option<PathBuf>,
    pub marked_bad: bool,
}

impl weaver_server_jobs::jobs::database::ScriptEffectsParameters for JobScriptEffects {
    fn parameters_mut(&mut self) -> &mut BTreeMap<String, String> {
        &mut self.parameters
    }
}

impl JobScriptEffects {
    pub fn apply_to_context(&self, context: &mut JobExecutionContext) {
        self.merge_parameters(&mut context.compatibility.parameters);
        if let Some(path) = &self.directory {
            context.working_directory = path.clone();
            context.final_directory = path.clone();
            context.compatibility.directory_kind = DirectoryKind::Local;
        }
        context.compatibility.final_directory_override = self.final_directory.clone();
        context.compatibility.marked_bad |= self.marked_bad;
    }

    pub fn merge_parameters(&self, parameters: &mut Vec<(String, String)>) {
        for (name, value) in &self.parameters {
            parameters.retain(|(key, _)| key != name);
            if !value.is_empty() {
                parameters.push((name.clone(), value.clone()));
            }
        }
    }
}

pub trait PostProcessingEffectsQueries {
    fn job_script_effects(&self, job_id: u64) -> Result<JobScriptEffects, StateError>;
    fn save_job_script_effects(
        &self,
        job_id: u64,
        effects: &JobScriptEffects,
    ) -> Result<JobScriptEffects, StateError>;
}

impl<D: PostprocDatabase> PostProcessingEffectsQueries for D {
    fn job_script_effects(&self, job_id: u64) -> Result<JobScriptEffects, StateError> {
        self.warm_script_effects()?;
        Ok(self
            .script_runtime()
            .effects_cache
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .as_ref()
            .and_then(|cache| cache.get(&job_id))
            .cloned()
            .unwrap_or_default())
    }

    fn save_job_script_effects(
        &self,
        job_id: u64,
        effects: &JobScriptEffects,
    ) -> Result<JobScriptEffects, StateError> {
        let datastore = self.datastore();
        let state = weaver_json::to_string(effects)
            .map_err(|error| StateError::Database(error.to_string()))?;
        let _writer = self
            .script_runtime()
            .effects_writer
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let saved = self.run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, WriteLabel::ApplyScriptDirective, |tx| {
                let state = state.clone();
                Box::pin(async move {
                    tx.execute("UPDATE script_output_state SET next_seq = next_seq WHERE singleton = 1", &[]).await?;
                    if tx.fetch_optional("SELECT 1 AS found FROM active_jobs WHERE job_id = {}", &[SqlArg::I64(job_id as i64)]).await?.is_none() {
                        return Err(StateError::Database("script job is no longer active".into()));
                    }
                    let mut current: JobScriptEffects = tx.fetch_optional("SELECT state FROM script_job_state WHERE job_id = {}", &[SqlArg::I64(job_id as i64)]).await?
                        .map(|row| weaver_json::from_str(&row.text("state")?).map_err(|error| StateError::Database(error.to_string()))).transpose()?.unwrap_or_default();
                    let change: JobScriptEffects = weaver_json::from_str(&state).map_err(|error| StateError::Database(error.to_string()))?;
                    current.parameters.extend(change.parameters);
                    super::directives::validate_parameter_size(current.parameters.iter().map(|(name, value)| (name.as_str(), value.as_str())))?;
                    if let Some(directory) = change.directory {
                        current.directory = Some(directory);
                        current.final_directory = None;
                    }
                    current.final_directory = change.final_directory.or(current.final_directory);
                    current.marked_bad |= change.marked_bad;
                    let stored = weaver_server_jobs::jobs::attribute_store::load_one(weaver_server_db::persistence::attribute_rows::AttributeReader::Tx(&mut *tx), job_id as i64).await?;
                    let mut metadata = stored.clone().list();
                    current.merge_parameters(&mut metadata);
                    super::directives::validate_parameter_size(metadata.iter().map(|(name, value)| (name.as_str(), value.as_str())))?;
                    weaver_server_jobs::jobs::attribute_store::write(tx, job_id as i64, &stored, &metadata).await?;
                    if let Some(directory) = &current.directory {
                        tx.execute("UPDATE active_jobs SET output_dir = {} WHERE job_id = {}", &[SqlArg::Text(directory.to_string_lossy().into_owned()), SqlArg::I64(job_id as i64)]).await?;
                    }
                    tx.execute("INSERT INTO script_job_state (job_id, state) VALUES ({}, {}) ON CONFLICT(job_id) DO UPDATE SET state = excluded.state", &[SqlArg::I64(job_id as i64), SqlArg::Text(weaver_json::to_string(&current).map_err(|error| StateError::Database(error.to_string()))?)]).await?;
                    Ok(current)
                })
            }).await
        })?;
        if let Some(cache) = self
            .script_runtime()
            .effects_cache
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .as_mut()
        {
            cache.insert(job_id, saved.clone());
        }
        Ok(saved)
    }
}

pub trait PostProcessingEffectsInternalQueries {
    fn job_script_effects_in_hand(&self, job_id: u64) -> Option<JobScriptEffects>;
    fn warm_script_effects(&self) -> Result<(), StateError>;
    fn lock_script_effects_writer(&self) -> std::sync::MutexGuard<'_, ()>;
    fn cache_script_effects(&self, job_id: u64, effects: JobScriptEffects);
    fn forget_script_effects(&self, job_id: u64);
    fn forget_script_effects_for(&self, job_ids: &[u64]);
}

impl<D: PostprocDatabase> PostProcessingEffectsInternalQueries for D {
    // The same, from memory alone: none while the effects were never read,
    // so a caller that must not read the database asks this.
    fn job_script_effects_in_hand(&self, job_id: u64) -> Option<JobScriptEffects> {
        self.script_runtime()
            .effects_cache
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .as_ref()
            .map(|cache| cache.get(&job_id).cloned().unwrap_or_default())
    }

    fn warm_script_effects(&self) -> Result<(), StateError> {
        if self
            .script_runtime()
            .effects_cache
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .is_some()
        {
            return Ok(());
        }
        let _writer = self
            .script_runtime()
            .effects_writer
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if self
            .script_runtime()
            .effects_cache
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .is_some()
        {
            return Ok(());
        }
        let datastore = self.datastore();
        let cache = self.run_sql_blocking_read(async move {
            SqlRuntime::fetch_all(
                datastore.read_exec(),
                "SELECT job_id, state FROM script_job_state",
                &[],
            )
            .await?
            .into_iter()
            .map(|row| {
                Ok((
                    row.i64("job_id")? as u64,
                    weaver_json::from_str(&row.text("state")?)
                        .map_err(|error| StateError::Database(error.to_string()))?,
                ))
            })
            .collect::<Result<BTreeMap<_, _>, StateError>>()
        })?;
        *self
            .script_runtime()
            .effects_cache
            .lock()
            .unwrap_or_else(|error| error.into_inner()) = Some(cache);
        Ok(())
    }

    // Serialises writes to `script_job_state` with the effects cache.
    fn lock_script_effects_writer(&self) -> std::sync::MutexGuard<'_, ()> {
        self.script_runtime()
            .effects_writer
            .lock()
            .unwrap_or_else(|error| error.into_inner())
    }

    // Callers hold `lock_script_effects_writer` across the committed write.
    fn cache_script_effects(&self, job_id: u64, effects: JobScriptEffects) {
        if let Some(cache) = self
            .script_runtime()
            .effects_cache
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .as_mut()
        {
            cache.insert(job_id, effects);
        }
    }

    fn forget_script_effects(&self, job_id: u64) {
        self.forget_script_effects_for(&[job_id]);
    }

    fn forget_script_effects_for(&self, job_ids: &[u64]) {
        let _writer = self
            .script_runtime()
            .effects_writer
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if let Some(cache) = self
            .script_runtime()
            .effects_cache
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .as_mut()
        {
            for job_id in job_ids {
                cache.remove(job_id);
            }
        }
    }
}

// Why a command a script gave was not applied.
#[derive(Debug, thiserror::Error)]
pub enum DirectiveRefused {
    #[error("command is not valid for a persisted job")]
    NotForJob,
    #[error("command requires a job")]
    NeedsJob,
    #[error("{0}")]
    Directory(#[from] ScriptDirectoryFault),
    #[error("{0}")]
    Parameters(#[from] ScriptStoreFault),
    #[error("{0}")]
    NotSaved(StateError),
    // The task that applied it did not finish.
    #[error("{0}")]
    Ended(#[from] tokio::task::JoinError),
}

pub fn apply_job_directive<D: PostprocDatabase>(
    db: &D,
    context: &mut JobExecutionContext,
    directive: Directive,
) -> Result<(), DirectiveRefused> {
    apply_persisted_directive(db, context, directive, false)
}

pub fn apply_queue_directive<D: PostprocDatabase>(
    db: &D,
    context: &mut JobExecutionContext,
    directive: Directive,
) -> Result<(), DirectiveRefused> {
    apply_persisted_directive(db, context, directive, true)
}

fn apply_persisted_directive<D: PostprocDatabase>(
    db: &D,
    context: &mut JobExecutionContext,
    directive: Directive,
    final_destination: bool,
) -> Result<(), DirectiveRefused> {
    let mut effects = JobScriptEffects::default();
    match directive {
        Directive::Parameter { name, value } => {
            effects.parameters.insert(name, value);
        }
        Directive::MarkBad => effects.marked_bad = true,
        Directive::Directory(path) => {
            effects.directory = Some(on_this_machine(validate_postprocessing_directory(
                db,
                context,
                &Location::local(path),
            )?)?)
        }
        Directive::FinalDirectory(path) => {
            let path = Location::local(path);
            effects.final_directory = Some(on_this_machine(if final_destination {
                validate_directory(db, context, &path)?
            } else {
                validate_postprocessing_directory(db, context, &path)?
            })?)
        }
        Directive::Name(_)
        | Directive::Category(_)
        | Directive::Priority(_)
        | Directive::Top(_)
        | Directive::Paused(_)
        | Directive::DupeKey(_)
        | Directive::DupeScore(_)
        | Directive::DupeMode(_) => return Err(DirectiveRefused::NotForJob),
    }
    let effects = db
        .save_job_script_effects(context.job_id, &effects)
        .map_err(DirectiveRefused::NotSaved)?;
    db.notify_script_effects(context.job_id);
    effects.apply_to_context(context);
    Ok(())
}

// Why a directory a script names is not one its job may use.
#[derive(Debug, thiserror::Error)]
pub enum ScriptDirectoryFault {
    #[error("script directory must be absolute")]
    NotAbsolute,
    #[error("script directory must exist")]
    Missing,
    #[error("script directory is not a directory")]
    NotDirectory,
    #[error("script directory contains a configured complete or category root")]
    HoldsRoot,
    #[error("script directory is outside the complete and category roots")]
    OutsideRoots,
    #[error("script directory has an existing output ownership marker")]
    OwnedOutput,
    #[error("script directory belongs to another job")]
    ForeignJob,
    #[error("post-processing directory must be this job's current or relocated owned output")]
    NotOwnOutput,
    // It is on a share, where no script of the job can work.
    #[error("{0}")]
    NotOnThisMachine(std::io::Error),
    // A configured complete or category folder did not resolve on disk.
    #[error("{0}")]
    RootUnresolved(std::io::Error),
    // The ownership marker of it, or of a folder above it, was not read, or
    // names another job.
    #[error("{0}")]
    OwnerUnread(DirectoryOwnerFault),
    #[error("{0}")]
    NotMarked(std::io::Error),
    #[error("{0}")]
    CategoriesUnread(Box<StateError>),
    // The outputs of the other jobs were not read.
    #[error("{0}")]
    OutputsUnread(Box<StateError>),
}

// A script answers with a path on this machine, and its effects keep one.
fn on_this_machine(path: Location) -> Result<PathBuf, ScriptDirectoryFault> {
    path.into_local()
        .map_err(ScriptDirectoryFault::NotOnThisMachine)
}

// The place a script was told of as `path`.
pub(super) fn told(path: &Path) -> Location {
    path.to_str()
        .map_or_else(|| Location::local(path), Location::from_text)
}

fn resolved(at: &Location) -> weaver_server_disk::store::Result<Location> {
    Disk::local().canonicalize_blocking(at)
}

fn configured_destination_root(root: &Location) -> std::io::Result<Location> {
    // The names on a share lead nowhere else, there or not.
    let Some(path) = root.local_path() else {
        return Ok(root.clone());
    };
    let mut prefix = std::path::absolute(path)?;
    let mut suffix = Vec::new();
    loop {
        match canonical(&prefix) {
            Ok(mut resolved) => {
                for component in suffix.into_iter().rev() {
                    if component == ".." {
                        resolved.pop();
                    } else {
                        resolved.push(component);
                    }
                }
                return Ok(Location::local(resolved));
            }
            Err(error) if error.cause() == Cause::NotFound => {
                let Some(component) = prefix.components().next_back() else {
                    return Err(error.into());
                };
                if !matches!(
                    component,
                    std::path::Component::Normal(_) | std::path::Component::ParentDir
                ) {
                    return Err(error.into());
                }
                suffix.push(component.as_os_str().to_os_string());
                prefix.pop();
            }
            Err(error) => return Err(error.into()),
        }
    }
}

pub fn validate_directory<D: PostprocDatabase>(
    db: &D,
    context: &JobExecutionContext,
    path: &Location,
) -> Result<Location, ScriptDirectoryFault> {
    validate_directory_owner(db, context, path, false)
}

pub fn validate_postprocessing_directory<D: PostprocDatabase>(
    db: &D,
    context: &JobExecutionContext,
    path: &Location,
) -> Result<Location, ScriptDirectoryFault> {
    let relocated = weaver_server_jobs::jobs::working_dir::is_relocated_output_dir(
        path,
        &told(&context.working_directory),
        weaver_server_base::jobs::ids::JobId(context.job_id),
    );
    let path = validate_directory_owner(db, context, path, relocated)?;
    if resolved(&told(&context.working_directory)).ok().as_ref() != Some(&path) && !relocated {
        return Err(ScriptDirectoryFault::NotOwnOutput);
    }
    if relocated {
        weaver_server_jobs::jobs::working_dir::mark_weaver_owned_output_dir(
            &path,
            weaver_server_base::jobs::ids::JobId(context.job_id),
        )
        .map_err(ScriptDirectoryFault::NotMarked)?;
    }
    Ok(path)
}

fn validate_directory_owner<D: PostprocDatabase>(
    db: &D,
    context: &JobExecutionContext,
    path: &Location,
    relocated: bool,
) -> Result<Location, ScriptDirectoryFault> {
    if path.local_path().is_some_and(|path| !path.is_absolute()) {
        return Err(ScriptDirectoryFault::NotAbsolute);
    }
    let path = resolved(path).map_err(|_| ScriptDirectoryFault::Missing)?;
    let is_directory = Disk::local()
        .stat_blocking(&path)
        .is_ok_and(|stat| stat.is_folder());
    if !is_directory {
        return Err(ScriptDirectoryFault::NotDirectory);
    }
    let complete_dir = context.compatibility.complete_dir.as_deref().map(told);
    let mut roots: Vec<Location> = complete_dir
        .as_ref()
        .map(configured_destination_root)
        .transpose()
        .map_err(ScriptDirectoryFault::RootUnresolved)?
        .into_iter()
        .collect();
    roots.extend(
        db.list_categories()
            .map_err(|error| ScriptDirectoryFault::CategoriesUnread(Box::new(error)))?
            .into_iter()
            .filter_map(|category| {
                category
                    .dest_dir
                    .map(|root| Location::from_text(&root))
                    .or_else(|| complete_dir.as_ref().map(|root| root.join(category.name)))
            })
            .map(|root| configured_destination_root(&root))
            .collect::<Result<Vec<_>, _>>()
            .map_err(ScriptDirectoryFault::RootUnresolved)?,
    );
    if roots.iter().any(|root| root.lies_in(&path)) {
        return Err(ScriptDirectoryFault::HoldsRoot);
    }
    let root = roots
        .iter()
        .find(|root| path.lies_in(root))
        .ok_or(ScriptDirectoryFault::OutsideRoots)?;
    let current = resolved(&told(&context.working_directory)).ok();
    let mut ancestor = path.clone();
    while ancestor != *root {
        weaver_server_jobs::jobs::working_dir::check_script_directory_owner(
            &ancestor,
            weaver_server_base::jobs::ids::JobId(context.job_id),
        )
        .map_err(ScriptDirectoryFault::OwnerUnread)?;
        let marker = ancestor.join(weaver_server_jobs::jobs::working_dir::OUTPUT_DIR_MARKER);
        if Disk::local().exists_blocking(&marker).unwrap_or(false)
            && current.as_ref() != Some(&ancestor)
            && !(relocated && ancestor == path)
        {
            return Err(ScriptDirectoryFault::OwnedOutput);
        }
        if !ancestor.pop() {
            break;
        }
    }
    // Include ancestors: a subdirectory of another job is not an unowned target.
    let datastore = db.datastore();
    let job_id = context.job_id as i64;
    let foreign = db.run_sql_blocking_read(async move {
        SqlRuntime::fetch_all(datastore.read_exec(), "SELECT output_dir FROM active_jobs WHERE job_id <> {} UNION ALL SELECT output_dir FROM job_history WHERE job_id <> {}", &[SqlArg::I64(job_id), SqlArg::I64(job_id)]).await?
            .into_iter().map(|row| row.opt_text("output_dir")).collect::<Result<Vec<_>, _>>()
    }).map_err(|error| ScriptDirectoryFault::OutputsUnread(Box::new(error)))?;
    for owned in foreign.into_iter().flatten() {
        if let Ok(owned) = resolved(&Location::from_text(&owned))
            && (path.lies_in(&owned) || owned.lies_in(&path))
        {
            return Err(ScriptDirectoryFault::ForeignJob);
        }
    }
    Ok(path)
}
