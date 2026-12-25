// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use crate::post_processing::database::PostprocDatabase;
use weaver_server_db::persistence::WriteLabel;
use weaver_server_db::persistence::error::ScriptStoreFault;
use weaver_server_db::persistence::store_fault::JobStoreFault;
// Durable state for post-processing: settings, the scripts root, and the
// per-job script results appended to the job's own rows.
//
// Settings live in the settings KV, and results live on `active_jobs` /
// `job_history` beside the summary the rest of the product already reads.
// What runs is kept as script instances, in tables of their own.

use crate::post_processing::events::PostProcessingEventsInvalidateQueueScriptAdmissionInternalQueries;
use crate::post_processing::output::PostProcessingOutputQueries;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use weaver_server_settings::settings::persistence::SettingsPersistenceQueries;
use weaver_server_settings::settings::queries::SettingsQueries;

use serde::{Deserialize, Serialize};
use weaver_server_disk::store::{Disk, Location};

use super::canonical;
use super::confinement::{
    ConfinementMode, ConfinementPolicy, ConfinementState, MAX_CONFINEMENT_PATHS,
};
use super::model::{
    PostProcessingFacts, PostProcessingResume, PostProcessingSettings, PostProcessingSummary,
    ScriptResult, StartedScript, UnwantedExtensionAction,
};
use weaver_server_db::persistence::sql_runtime::{SqlArg, SqlRuntime, SqlTx, max_rows_for_engine};
use weaver_server_db::persistence::{StateError, StoreFault};

pub const SETTINGS_KEY: &str = "post_processing.settings.v2";
pub use weaver_server_settings::settings::keys::SCRIPT_DIRECTORY_KEY;

#[derive(Debug, thiserror::Error)]
pub enum ScriptDirectoryError {
    #[error("scripts directory must be an absolute path")]
    RelativePath,
    #[error("scripts directory is not a directory: {0}")]
    NotDirectory(PathBuf),
    #[error("scripts directory could not be prepared: {0}")]
    Io(#[from] std::io::Error),
}

impl From<ScriptDirectoryError> for StoreFault {
    fn from(error: ScriptDirectoryError) -> Self {
        Self::Scripts(Box::new(error))
    }
}

impl From<weaver_server_disk::store::DiskError> for ScriptDirectoryError {
    fn from(error: weaver_server_disk::store::DiskError) -> Self {
        Self::Io(error.into())
    }
}

// Create, canonicalize, and prove that a scripts root can be listed.
//
// A read-only bind mount is valid when it already exists: only creating a
// previously absent directory requires write access to its parent.
pub fn normalize_script_directory(path: &Path) -> Result<PathBuf, ScriptDirectoryError> {
    if !path.is_absolute() {
        return Err(ScriptDirectoryError::RelativePath);
    }
    let disk = Disk::local();
    disk.create_dir_all_blocking(&Location::local(path))?;
    let directory = canonical(path)?;
    let at = Location::local(&directory);
    if !disk.stat_blocking(&at).is_ok_and(|stat| stat.is_folder()) {
        return Err(ScriptDirectoryError::NotDirectory(directory));
    }
    disk.list_blocking(&at).map(drop)?;
    Ok(directory)
}

pub trait PostProcessingSettingsQueries {
    fn initialize_post_processing_script_directory(
        &self,
        data_dir: &Path,
        env_seed: Option<&Path>,
    ) -> Result<PathBuf, StateError>;
    fn post_processing_script_directory(&self) -> Result<PathBuf, StateError>;
    fn replace_post_processing_script_directory(
        &self,
        directory: &Path,
    ) -> Result<bool, StateError>;
    fn post_processing_settings(&self) -> Result<PostProcessingSettings, StateError>;
    fn save_post_processing_settings(
        &self,
        settings: &PostProcessingSettings,
    ) -> Result<(), StateError>;
    fn save_post_processing_settings_preserving_extensions(
        &self,
        settings: PostProcessingSettings,
        preserve_extensions: bool,
    ) -> Result<PostProcessingSettings, StateError>;
    fn save_script_settings(
        &self,
        settings: PostProcessingSettings,
        preserve_extensions: bool,
        confinement_paths: Option<Vec<PathBuf>>,
    ) -> Result<PostProcessingSettings, StateError>;
    fn script_confinement(&self) -> &ConfinementState;
    fn confinement_paths(&self) -> Result<Arc<[PathBuf]>, StateError>;
    fn category_dirs(&self) -> Result<Vec<PathBuf>, StateError>;
    fn confinement_policy(
        &self,
        settings: &PostProcessingSettings,
    ) -> Result<ConfinementPolicy, StateError>;
    fn save_unacceptable_extensions(
        &self,
        extensions: Vec<String>,
    ) -> Result<PostProcessingSettings, StateError>;
    fn save_unwanted_extension_action(
        &self,
        action: UnwantedExtensionAction,
    ) -> Result<PostProcessingSettings, StateError>;
    fn save_job_post_processing_results(
        &self,
        job_id: u64,
        summary: PostProcessingSummary,
        results: &[ScriptResult],
    ) -> Result<(), StateError>;
    fn job_post_processing_results(&self, job_id: u64) -> Result<Vec<ScriptResult>, StateError>;
    fn job_post_processing_results_many(
        &self,
        job_ids: &[u64],
    ) -> Result<std::collections::HashMap<u64, Vec<ScriptResult>>, StateError>;
    fn mark_job_post_processing_running(&self, job_id: u64) -> Result<(), StateError>;
    fn mark_job_post_processing_resumed(
        &self,
        job_id: u64,
        resume: &PostProcessingResume,
    ) -> Result<(), StateError>;
    fn record_job_scripts_started(
        &self,
        job_id: u64,
        started: &[StartedScript],
    ) -> Result<(), StateError>;
    fn save_job_post_processing_progress(
        &self,
        job_id: u64,
        results: &[ScriptResult],
    ) -> Result<(), StateError>;
    fn record_job_post_processing_facts(
        &self,
        job_id: u64,
        facts: &PostProcessingFacts,
    ) -> Result<(), StateError>;
    fn job_post_processing_facts(
        &self,
        job_id: u64,
    ) -> Result<Option<PostProcessingFacts>, StateError>;
    fn job_post_processing_resume(
        &self,
        job_id: u64,
    ) -> Result<Option<PostProcessingResume>, StateError>;
    fn recover_interrupted_post_processing(&self) -> Result<u64, StateError>;
    fn job_post_processing_summary(
        &self,
        job_id: u64,
    ) -> Result<Option<PostProcessingSummary>, StateError>;
}

impl<D: PostprocDatabase> PostProcessingSettingsQueries for D {
    // Return the persisted scripts root, seeding it exactly once when absent.
    //
    // Environment input is intentionally accepted only here; a stored value
    // is always authoritative after this first settlement.
    fn initialize_post_processing_script_directory(
        &self,
        data_dir: &Path,
        env_seed: Option<&Path>,
    ) -> Result<PathBuf, StateError> {
        let directory = match self.get_setting(SCRIPT_DIRECTORY_KEY)? {
            Some(directory) => PathBuf::from(directory),
            None => {
                let candidate = env_seed
                    .map(Path::to_path_buf)
                    .unwrap_or_else(|| data_dir.join("scripts"));
                let directory = normalize_script_directory(&candidate)
                    .map_err(|error| StateError::Database(error.into()))?;
                self.set_setting(SCRIPT_DIRECTORY_KEY, &directory.to_string_lossy())?;
                directory
            }
        };
        Ok(directory)
    }

    fn post_processing_script_directory(&self) -> Result<PathBuf, StateError> {
        self.get_setting(SCRIPT_DIRECTORY_KEY)?
            .map(PathBuf::from)
            .ok_or_else(|| StateError::from(ScriptStoreFault::NoDirectory))
    }

    // Persist a validated directory and, in the same transaction, turn off
    // every instance: each names a script, and a name in the new directory
    // is not the script the operator wired up. What was saved in them is
    // kept. Script files themselves are never touched.
    fn replace_post_processing_script_directory(
        &self,
        directory: &Path,
    ) -> Result<bool, StateError> {
        let datastore = self.datastore();
        let directory = directory.to_string_lossy().to_string();
        let result = self.run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(
                &datastore,
                WriteLabel::ReplacePostProcessingScriptDirectory,
                |tx| {
                    let directory = directory.clone();
                    Box::pin(async move {
                        let existing = tx
                            .fetch_optional(
                                "SELECT value FROM settings WHERE key = {}",
                                &[SqlArg::Text(SCRIPT_DIRECTORY_KEY.to_string())],
                            )
                            .await?
                            .map(|row| row.text("value"))
                            .transpose()?;
                        if existing.as_deref() == Some(directory.as_str()) {
                            return Ok(false);
                        }
                        tx.execute(
                            "INSERT INTO settings (key, value) VALUES ({}, {})
                             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                            &[
                                SqlArg::Text(SCRIPT_DIRECTORY_KEY.to_string()),
                                SqlArg::Text(directory),
                            ],
                        )
                        .await?;
                        tx.execute(
                            "UPDATE script_instances SET enabled = {}",
                            &[SqlArg::Bool(false)],
                        )
                        .await?;
                        Ok(true)
                    })
                },
            )
            .await
        });
        self.invalidate_queue_script_admission();
        result
    }

    // The stored settings, or the defaults when none are stored or the stored
    // value does not parse. A read that failed is still an error.
    fn post_processing_settings(&self) -> Result<PostProcessingSettings, StateError> {
        Ok(stored_settings(self.get_setting(SETTINGS_KEY)?.as_deref()))
    }

    fn save_post_processing_settings(
        &self,
        settings: &PostProcessingSettings,
    ) -> Result<(), StateError> {
        let settings = settings.clone().normalized().map_err(state_err)?;
        let previous = self.post_processing_settings()?;
        let result = self.set_setting(SETTINGS_KEY, &to_json(&settings)?);
        self.invalidate_queue_script_admission();
        result?;
        if retention_lowered(&previous, &settings) {
            self.request_script_output_trim();
        }
        Ok(())
    }

    // Save a full settings update while optionally retaining the extension
    // policy already stored in the settings document. The read, merge, and
    // write share one transaction so an omitted GraphQL field cannot erase a
    // concurrent extension-policy update.
    fn save_post_processing_settings_preserving_extensions(
        &self,
        settings: PostProcessingSettings,
        preserve_extensions: bool,
    ) -> Result<PostProcessingSettings, StateError> {
        self.save_script_settings(settings, preserve_extensions, None)
    }

    // [`Self::save_post_processing_settings_preserving_extensions`], with the
    // directories scripts may write replaced in the same transaction when
    // there are any to save. They are taken as validated.
    fn save_script_settings(
        &self,
        settings: PostProcessingSettings,
        preserve_extensions: bool,
        confinement_paths: Option<Vec<PathBuf>>,
    ) -> Result<PostProcessingSettings, StateError> {
        // Held until the rows are written, so that no run started meanwhile
        // keeps the directories they replace.
        let mut known = confinement_paths
            .is_some()
            .then(|| self.script_runtime().confinement.paths());
        let result = self.merge_post_processing_settings(
            WriteLabel::SaveScriptSettings,
            confinement_paths,
            move |stored| {
                let mut settings = settings.clone();
                if preserve_extensions {
                    settings.unacceptable_extensions = stored.unacceptable_extensions.clone();
                }
                // The action is saved on its own, never with the rest.
                settings.unwanted_extension_action = stored.unwanted_extension_action;
                settings
            },
        );
        if let Some(known) = known.as_mut() {
            **known = None;
        }
        result
    }

    // What the running server keeps for confining scripts.
    fn script_confinement(&self) -> &ConfinementState {
        &self.script_runtime().confinement
    }

    // The directories the operator lets every script write, in the order they
    // were saved. Read once and kept until they are saved again.
    fn confinement_paths(&self) -> Result<Arc<[PathBuf]>, StateError> {
        let mut known = self.script_runtime().confinement.paths();
        if let Some(paths) = known.as_ref() {
            return Ok(Arc::clone(paths));
        }
        let datastore = self.datastore();
        let paths: Arc<[PathBuf]> = self
            .run_sql_blocking_read(async move {
                SqlRuntime::fetch_all(
                    datastore.read_exec(),
                    "SELECT path FROM script_confinement_paths ORDER BY position LIMIT {}",
                    &[SqlArg::I64(MAX_CONFINEMENT_PATHS as i64)],
                )
                .await?
                .into_iter()
                .map(|row| row.text("path").map(PathBuf::from))
                .collect::<Result<Vec<_>, _>>()
            })?
            .into();
        *known = Some(Arc::clone(&paths));
        Ok(paths)
    }

    // The folders categories deliver to, where one was given its own.
    fn category_dirs(&self) -> Result<Vec<PathBuf>, StateError> {
        let datastore = self.datastore();
        self.run_sql_blocking_read(async move {
            SqlRuntime::fetch_all(
                datastore.read_exec(),
                "SELECT dest_dir FROM categories WHERE dest_dir <> '' ORDER BY name",
                &[],
            )
            .await?
            .into_iter()
            .map(|row| row.text("dest_dir").map(PathBuf::from))
            .collect()
        })
    }

    // How a run started under `settings` is confined.
    fn confinement_policy(
        &self,
        settings: &PostProcessingSettings,
    ) -> Result<ConfinementPolicy, StateError> {
        Ok(ConfinementPolicy {
            mode: match (settings.confine_scripts, settings.require_confinement) {
                (false, _) => ConfinementMode::Off,
                (true, false) => ConfinementMode::WhereSupported,
                (true, true) => ConfinementMode::Required,
            },
            config_dir: self
                .script_runtime()
                .confinement
                .config_dir()
                .map(Path::to_path_buf),
            paths: self.confinement_paths()?,
            category_dirs: self.category_dirs()?,
            scratch_dir: None,
        })
    }

    // Replace the unwanted extension list and keep every other setting as
    // stored, in the same transaction as the read so a concurrent save of the
    // other settings is not undone.
    fn save_unacceptable_extensions(
        &self,
        extensions: Vec<String>,
    ) -> Result<PostProcessingSettings, StateError> {
        self.merge_post_processing_settings(
            WriteLabel::SaveUnacceptableExtensions,
            None,
            move |stored| PostProcessingSettings {
                unacceptable_extensions: extensions.clone(),
                ..stored.clone()
            },
        )
    }

    // Replace what a job holding an unwanted extension comes to and keep
    // every other setting as stored, in the read's transaction.
    fn save_unwanted_extension_action(
        &self,
        action: UnwantedExtensionAction,
    ) -> Result<PostProcessingSettings, StateError> {
        self.merge_post_processing_settings(
            WriteLabel::SaveUnwantedExtensionAction,
            None,
            move |stored| PostProcessingSettings {
                unwanted_extension_action: action,
                ..stored.clone()
            },
        )
    }

    // Stamp a job's script results and rollup summary onto whichever of its rows exist.
    fn save_job_post_processing_results(
        &self,
        job_id: u64,
        summary: PostProcessingSummary,
        results: &[ScriptResult],
    ) -> Result<(), StateError> {
        let datastore = self.datastore();
        let job_id = job_id_i64(job_id)?;
        let summary = summary.as_str().to_string();
        let results_json = if results.is_empty() {
            None
        } else {
            Some(to_json(&results)?)
        };
        self.run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(
                &datastore,
                WriteLabel::SaveJobPostProcessingResults,
                |tx| {
                    let summary = summary.clone();
                    let results_json = results_json.clone();
                    Box::pin(async move {
                        for table in ["active_jobs", "job_history"] {
                            tx.execute(
                                &format!(
                                    "UPDATE {table} SET post_processing_summary = {{}},
                                        script_results_json = {{}}
                                  WHERE job_id = {{}}"
                                ),
                                &[
                                    SqlArg::Text(summary.clone()),
                                    SqlArg::OptText(results_json.clone()),
                                    SqlArg::I64(job_id),
                                ],
                            )
                            .await?;
                        }
                        Ok(())
                    })
                },
            )
            .await
        })
    }

    // The job's script results, preferring the live row and falling back to history.
    fn job_post_processing_results(&self, job_id: u64) -> Result<Vec<ScriptResult>, StateError> {
        let datastore = self.datastore();
        let job_id = job_id_i64(job_id)?;
        self.run_sql_blocking_read(async move {
            for table in ["active_jobs", "job_history"] {
                let row = SqlRuntime::fetch_optional(
                    datastore.read_exec(),
                    &format!("SELECT script_results_json FROM {table} WHERE job_id = {{}}"),
                    &[SqlArg::I64(job_id)],
                )
                .await?;
                if let Some(row) = row
                    && let Some(json) = row.opt_text("script_results_json")?
                {
                    return from_json::<Vec<ScriptResult>>(&json);
                }
            }
            Ok(vec![])
        })
    }

    // The script results of each of `job_ids` that has any recorded, the same
    // results `job_post_processing_results` returns for it: a live row's
    // results win over its history row's. A job with none is left out.
    fn job_post_processing_results_many(
        &self,
        job_ids: &[u64],
    ) -> Result<std::collections::HashMap<u64, Vec<ScriptResult>>, StateError> {
        let mut wanted = job_ids
            .iter()
            .map(|job_id| job_id_i64(*job_id))
            .collect::<Result<Vec<_>, _>>()?;
        wanted.sort_unstable();
        wanted.dedup();
        let datastore = self.datastore();
        self.run_sql_blocking_read(async move {
            let chunk_size = max_rows_for_engine(datastore.engine(), 1);
            let mut found = std::collections::HashMap::new();
            for table in ["active_jobs", "job_history"] {
                let unresolved: Vec<i64> = wanted
                    .iter()
                    .copied()
                    .filter(|job_id| !found.contains_key(&(*job_id as u64)))
                    .collect();
                for chunk in unresolved.chunks(chunk_size) {
                    let placeholders = vec!["{}"; chunk.len()].join(", ");
                    let rows = SqlRuntime::fetch_all(
                        datastore.read_exec(),
                        &format!(
                            "SELECT job_id, script_results_json FROM {table}
                              WHERE job_id IN ({placeholders})
                                AND script_results_json IS NOT NULL"
                        ),
                        &chunk.iter().copied().map(SqlArg::I64).collect::<Vec<_>>(),
                    )
                    .await?;
                    for row in rows {
                        let job_id = row.i64("job_id")? as u64;
                        if let Some(json) = row.opt_text("script_results_json")? {
                            found.insert(job_id, from_json::<Vec<ScriptResult>>(&json)?);
                        }
                    }
                }
            }
            found.retain(|_, results: &mut Vec<ScriptResult>| !results.is_empty());
            Ok(found)
        })
    }

    // Record that a job's scripts have started, so a crash is recoverable.
    fn mark_job_post_processing_running(&self, job_id: u64) -> Result<(), StateError> {
        self.mark_job_post_processing_resumed(job_id, &PostProcessingResume::default())
    }

    // Record that a job's pass is under way again, carrying over the entries
    // that had started and the results the earlier pass left. A fresh pass
    // carries over nothing.
    fn mark_job_post_processing_resumed(
        &self,
        job_id: u64,
        resume: &PostProcessingResume,
    ) -> Result<(), StateError> {
        let datastore = self.datastore();
        let job_id = job_id_i64(job_id)?;
        let started = to_json(&resume.started)?;
        let results = if resume.results.is_empty() {
            None
        } else {
            Some(to_json(&resume.results)?)
        };
        self.run_sql_blocking(async move {
            SqlRuntime::execute(
                datastore.write_exec(),
                "UPDATE active_jobs SET post_processing_summary = 'running',
                        post_processing_started = {},
                        script_results_json = {}
                  WHERE job_id = {}",
                &[
                    SqlArg::Text(started),
                    SqlArg::OptText(results),
                    SqlArg::I64(job_id),
                ],
            )
            .await?;
            Ok(())
        })
    }

    // Record the entries of a job's list that have started, written before
    // the newest of them starts.
    fn record_job_scripts_started(
        &self,
        job_id: u64,
        started: &[StartedScript],
    ) -> Result<(), StateError> {
        let datastore = self.datastore();
        let job_id = job_id_i64(job_id)?;
        let started = to_json(&started)?;
        self.run_sql_blocking(async move {
            SqlRuntime::execute(
                datastore.write_exec(),
                "UPDATE active_jobs SET post_processing_started = {} WHERE job_id = {}",
                &[SqlArg::Text(started), SqlArg::I64(job_id)],
            )
            .await?;
            Ok(())
        })
    }

    // Record the results a job's pass has so far, leaving its summary as
    // `running`, so a restart keeps what already finished.
    fn save_job_post_processing_progress(
        &self,
        job_id: u64,
        results: &[ScriptResult],
    ) -> Result<(), StateError> {
        let datastore = self.datastore();
        let job_id = job_id_i64(job_id)?;
        let results = if results.is_empty() {
            None
        } else {
            Some(to_json(&results)?)
        };
        self.run_sql_blocking(async move {
            SqlRuntime::execute(
                datastore.write_exec(),
                "UPDATE active_jobs SET script_results_json = {} WHERE job_id = {}",
                &[SqlArg::OptText(results), SqlArg::I64(job_id)],
            )
            .await?;
            Ok(())
        })
    }

    // Record what a job's scripts are told about how its download ended,
    // written when the pass begins.
    fn record_job_post_processing_facts(
        &self,
        job_id: u64,
        facts: &PostProcessingFacts,
    ) -> Result<(), StateError> {
        let datastore = self.datastore();
        let job_id = job_id_i64(job_id)?;
        let facts = to_json(facts)?;
        self.run_sql_blocking(async move {
            SqlRuntime::execute(
                datastore.write_exec(),
                "UPDATE active_jobs SET post_processing_outcome = {} WHERE job_id = {}",
                &[SqlArg::Text(facts), SqlArg::I64(job_id)],
            )
            .await?;
            Ok(())
        })
    }

    // What a restored job's scripts were told when its pass began, or `None`
    // when no pass began under a weaver that kept it.
    fn job_post_processing_facts(
        &self,
        job_id: u64,
    ) -> Result<Option<PostProcessingFacts>, StateError> {
        let datastore = self.datastore();
        let job_id = job_id_i64(job_id)?;
        self.run_sql_blocking_read(async move {
            let row = SqlRuntime::fetch_optional(
                datastore.read_exec(),
                "SELECT post_processing_outcome FROM active_jobs WHERE job_id = {}",
                &[SqlArg::I64(job_id)],
            )
            .await?;
            match row
                .map(|row| row.opt_text("post_processing_outcome"))
                .transpose()?
                .flatten()
            {
                Some(json) => Ok(Some(from_json::<PostProcessingFacts>(&json)?)),
                None => Ok(None),
            }
        })
    }

    // What an interrupted pass left for a restored job, or `None` when the
    // job has no record of which entries started, as a job whose pass began
    // under an older weaver does not.
    fn job_post_processing_resume(
        &self,
        job_id: u64,
    ) -> Result<Option<PostProcessingResume>, StateError> {
        let datastore = self.datastore();
        let job_id = job_id_i64(job_id)?;
        self.run_sql_blocking_read(async move {
            let Some(row) = SqlRuntime::fetch_optional(
                datastore.read_exec(),
                "SELECT post_processing_started, script_results_json
                   FROM active_jobs WHERE job_id = {}",
                &[SqlArg::I64(job_id)],
            )
            .await?
            else {
                return Ok(None);
            };
            let Some(started) = row.opt_text("post_processing_started")? else {
                return Ok(None);
            };
            let results = match row.opt_text("script_results_json")? {
                Some(json) => from_json::<Vec<ScriptResult>>(&json)?,
                None => vec![],
            };
            Ok(Some(PostProcessingResume {
                started: from_json::<Vec<StartedScript>>(&started)?,
                results,
            }))
        })
    }

    // Mark every job that was mid-post-processing when weaver stopped.
    //
    // One statement replaces the old run/attempt sweep: a `running` summary is
    // only ever left behind by a process that died, because a completed pass
    // always overwrites it.
    fn recover_interrupted_post_processing(&self) -> Result<u64, StateError> {
        let datastore = self.datastore();
        self.run_sql_blocking(async move {
            SqlRuntime::execute(
                datastore.write_exec(),
                "UPDATE active_jobs SET post_processing_summary = 'interrupted'
                  WHERE post_processing_summary = 'running'",
                &[],
            )
            .await
        })
    }

    // The summary currently recorded for a job, used by restart recovery.
    fn job_post_processing_summary(
        &self,
        job_id: u64,
    ) -> Result<Option<PostProcessingSummary>, StateError> {
        let datastore = self.datastore();
        let job_id = job_id_i64(job_id)?;
        self.run_sql_blocking_read(async move {
            let row = SqlRuntime::fetch_optional(
                datastore.read_exec(),
                "SELECT post_processing_summary FROM active_jobs WHERE job_id = {}",
                &[SqlArg::I64(job_id)],
            )
            .await?;
            Ok(row
                .map(|row| row.opt_text("post_processing_summary"))
                .transpose()?
                .flatten()
                .and_then(|value| PostProcessingSummary::from_persisted(&value)))
        })
    }
}

pub trait PostProcessingSettingsInternalQueries {
    fn post_processing_script_admission(
        &self,
    ) -> Result<(PostProcessingSettings, PathBuf), StateError>;
}

impl<D: PostprocDatabase> PostProcessingSettingsInternalQueries for D {
    // Read the settings and the scripts root from one database snapshot.
    fn post_processing_script_admission(
        &self,
    ) -> Result<(PostProcessingSettings, PathBuf), StateError> {
        let datastore = self.datastore();
        self.run_sql_blocking(async move {
            let rows = SqlRuntime::fetch_all(
                datastore.read_exec(),
                "SELECT key, value FROM settings WHERE key IN ({}, {})",
                &[
                    SqlArg::Text(SETTINGS_KEY.to_string()),
                    SqlArg::Text(SCRIPT_DIRECTORY_KEY.to_string()),
                ],
            )
            .await?;
            let mut settings = None;
            let mut script_directory = None;
            for row in rows {
                match row.text("key")?.as_str() {
                    SETTINGS_KEY => settings = Some(row.text("value")?),
                    SCRIPT_DIRECTORY_KEY => script_directory = Some(row.text("value")?),
                    _ => {}
                }
            }
            Ok((
                stored_settings(settings.as_deref()),
                script_directory
                    .map(PathBuf::from)
                    .ok_or_else(|| StateError::from(ScriptStoreFault::NoDirectory))?,
            ))
        })
    }
}

trait PostProcessingSettingsLocalQueries {
    fn merge_post_processing_settings<M>(
        &self,
        label: WriteLabel,
        confinement_paths: Option<Vec<PathBuf>>,
        merge: M,
    ) -> Result<PostProcessingSettings, StateError>
    where
        M: Fn(&PostProcessingSettings) -> PostProcessingSettings + Send + Sync + 'static;
}

impl<D: PostprocDatabase> PostProcessingSettingsLocalQueries for D {
    // Read the stored settings, merge an update into them, normalize, and
    // write the result back, all in one transaction. The script directories
    // are replaced in it too, when there are any to save.
    fn merge_post_processing_settings<M>(
        &self,
        label: WriteLabel,
        confinement_paths: Option<Vec<PathBuf>>,
        merge: M,
    ) -> Result<PostProcessingSettings, StateError>
    where
        M: Fn(&PostProcessingSettings) -> PostProcessingSettings + Send + Sync + 'static,
    {
        let datastore = self.datastore();
        let default_settings = to_json(&PostProcessingSettings::default())?;
        let merge = Arc::new(merge);
        let confinement_paths = confinement_paths
            .map(|paths| {
                paths
                    .into_iter()
                    .map(|path| path.into_os_string().into_string())
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(|_| StateError::from(ScriptStoreFault::FolderNotText))
            })
            .transpose()?
            .map(Arc::<[String]>::from);
        let result = self.run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(
                &datastore,
                label,
                |tx| {
                    let default_settings = default_settings.clone();
                    let merge = Arc::clone(&merge);
                    let confinement_paths = confinement_paths.clone();
                    Box::pin(async move {
                        tx.execute(
                            "INSERT INTO settings (key, value) VALUES ({}, {})\n                             ON CONFLICT(key) DO NOTHING",
                            &[
                                SqlArg::Text(SETTINGS_KEY.to_string()),
                                SqlArg::Text(default_settings),
                            ],
                        )
                        .await?;
                        let select_sql = match tx {
                            SqlTx::Postgres(_) => {
                                "SELECT value FROM settings WHERE key = {} FOR UPDATE"
                            }
                            SqlTx::Sqlite(_) => "SELECT value FROM settings WHERE key = {}",
                        };
                        let stored = tx
                            .fetch_optional(select_sql, &[SqlArg::Text(SETTINGS_KEY.to_string())])
                            .await?
                            .ok_or_else(|| {
                                StateError::from(ScriptStoreFault::SettingsGone)
                            })?
                            .text("value")?;
                        let stored = stored_settings(Some(&stored));
                        let settings = merge(&stored).normalized().map_err(state_err)?;
                        let lowered = retention_lowered(&stored, &settings);
                        tx.execute(
                            "INSERT INTO settings (key, value) VALUES ({}, {})\n                             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                            &[
                                SqlArg::Text(SETTINGS_KEY.to_string()),
                                SqlArg::Text(to_json(&settings)?),
                            ],
                        )
                        .await?;
                        if let Some(paths) = confinement_paths {
                            tx.execute("DELETE FROM script_confinement_paths", &[])
                                .await?;
                            if !paths.is_empty() {
                                let rows = vec!["({}, {})"; paths.len()].join(", ");
                                let values = (0_i64..)
                                    .zip(paths.iter())
                                    .flat_map(|(position, path)| {
                                        [SqlArg::I64(position), SqlArg::Text(path.clone())]
                                    })
                                    .collect::<Vec<_>>();
                                tx.execute(
                                    &format!(
                                        "INSERT INTO script_confinement_paths (position, path) VALUES {rows}"
                                    ),
                                    &values,
                                )
                                .await?;
                            }
                        }
                        Ok((settings, lowered))
                    })
                },
            )
            .await
        });
        self.invalidate_queue_script_admission();
        let (settings, lowered) = result?;
        if lowered {
            self.request_script_output_trim();
        }
        Ok(settings)
    }
}

// Whether `next` keeps fewer runs than `previous` did. Raising a limit
// deletes nothing, so it needs no trim.
fn retention_lowered(previous: &PostProcessingSettings, next: &PostProcessingSettings) -> bool {
    let (previous, next) = (&previous.event_scripts, &next.event_scripts);
    next.script_output_runs_per_job < previous.script_output_runs_per_job
        || next.script_output_failed_runs_per_job < previous.script_output_failed_runs_per_job
}

fn job_id_i64(job_id: u64) -> Result<i64, StateError> {
    i64::try_from(job_id).map_err(|_| StateError::from(JobStoreFault::IdRange))
}

// Every read of the stored settings goes through here. A stored value that
// does not parse is logged, by key and never by what it holds, and the
// defaults stand in; the value is left as stored until the operator saves.
fn stored_settings(raw: Option<&str>) -> PostProcessingSettings {
    let Some(raw) = raw else {
        return PostProcessingSettings::default();
    };
    from_json(raw).unwrap_or_else(|_| {
        tracing::error!(
            setting = SETTINGS_KEY,
            "the stored post-processing settings do not parse; the defaults apply until they are saved again"
        );
        PostProcessingSettings::default()
    })
}

pub fn to_json<T: Serialize>(value: &T) -> Result<String, StateError> {
    weaver_json::to_string(value).map_err(state_err)
}

fn from_json<T: for<'de> Deserialize<'de>>(value: &str) -> Result<T, StateError> {
    weaver_json::from_str(value).map_err(state_err)
}

fn state_err(error: impl Into<weaver_server_db::persistence::StoreFault>) -> StateError {
    StateError::Database(error.into())
}
