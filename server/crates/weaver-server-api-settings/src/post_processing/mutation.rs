// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::path::PathBuf;
use weaver_server_core::history::queries::HistoryQueries;
use weaver_server_core::post_processing::events::PostProcessingEventsCancelEventScriptsQueries;
use weaver_server_core::post_processing::instances::PostProcessingInstancesQueries;
use weaver_server_core::post_processing::preset::PostProcessingPresetQueries;
use weaver_server_core::post_processing::secrets::PostProcessingSecretsQueries;
use weaver_server_core::post_processing::settings::PostProcessingSettingsQueries;
use weaver_server_core::post_processing::test_run::PostProcessingTestRunQueries;

use crate::post_processing::query::directory_view;
use graphql_turbo::ErrorExtensions;
use graphql_turbo::{Context, Object, Result};
use weaver_server_api_core::auth::{
    AdminGuard, ControlGuard, FreshAdminGuard, graphql_error, invalid_input, not_found,
};
use weaver_server_api_core::observability::{
    scheduler_error, spawn_blocking_with, state_code, state_error,
};
use weaver_server_api_core::refusal_code::RefusalCode;
use weaver_server_api_core::secret_text::SecretTextReason;
use weaver_server_api_shared::scripts::{read_scripts, refusal_error, require_scripts_offered};
use weaver_server_api_types::post_processing::types::{
    PostProcessingSettingsGql, PostProcessingSettingsInput, ScriptInstanceGql, ScriptInstanceInput,
    ScriptKindGql, ScriptTestRunGql, SecretGql, UnwantedExtensionActionGql,
};
use weaver_server_core::jobs::ids::JobId;
use weaver_server_core::post_processing::confinement::{
    ConfinementPathError, validate_operator_paths,
};
use weaver_server_core::post_processing::executor::{
    PostProcessingExecutor, RerunRefused, strict_security_enabled,
};
use weaver_server_core::post_processing::instances::InstanceTrigger;
use weaver_server_core::post_processing::instances::ScriptInstance;
use weaver_server_core::post_processing::instances::ScriptInstanceDraft;
use weaver_server_core::post_processing::instances::ScriptInstanceError;
use weaver_server_core::post_processing::listing::ListingError;
use weaver_server_core::post_processing::listing::resolve_script;
use weaver_server_core::post_processing::model::{
    DirectoryKind, PipelineOutcome, PostProcessingSettings, ScriptName,
};
use weaver_server_core::post_processing::preset::HeaderSetupError;
use weaver_server_core::post_processing::runner::{CompatibilityFacts, JobExecutionContext};
use weaver_server_core::post_processing::secrets::SecretError;
use weaver_server_core::post_processing::settings::ScriptDirectoryError;
use weaver_server_core::post_processing::settings::normalize_script_directory;
use weaver_server_core::post_processing::test_run::ScriptTestError;
use weaver_server_core::post_processing::test_run::start_script_test;
use weaver_server_core::secrets::{SecretUse, SecretUseKind};
use weaver_server_core::settings::SharedConfig;
use weaver_server_core::{Database, SchedulerHandle};
use weaver_server_disk::store::Location;

fn parse_script_name(value: String) -> Result<ScriptName> {
    ScriptName::new(value).map_err(|error| invalid_input(error.to_string()))
}

// Run blocking store work off the async threads; its errors are already the
// answer.
async fn blocking<T, F>(work: F) -> Result<T>
where
    T: Send + 'static,
    F: FnOnce() -> Result<T> + Send + 'static,
{
    spawn_blocking_with(work, |error| error).await
}

// A script job can only be pointed at a script that is there to run. One whose
// script has since gone can still be edited, so long as it keeps naming it.
async fn require_script(ctx: &Context<'_>, script: &ScriptName) -> Result<()> {
    let script = script.clone();
    read_scripts(ctx, move |directory| {
        resolve_script(directory, &script).map(drop)
    })
    .await?
    .map_err(listing_error)
}

// A named script that is not there to run, or a manifest the script
// directory holds that does not parse.
pub(super) fn listing_error(error: ListingError) -> graphql_turbo::Error {
    let message = error.to_string();
    match error {
        ListingError::NotFound(_) => not_found(message),
        ListingError::Validation(_) => invalid_input(message),
        ListingError::Io(_) => graphql_error(RefusalCode::Internal, message),
        ListingError::Manifest(_) => graphql_error(RefusalCode::ScriptHeaderInvalid, message),
    }
}

// An input refused for the secret of `name` in it.
fn input_secret_refusal(reason: SecretTextReason, input: &str, name: &str) -> graphql_turbo::Error {
    reason
        .refusal_of(name)
        .extend_with(|_, extensions| extensions.set("input", input))
}

fn instance_error(error: ScriptInstanceError) -> graphql_turbo::Error {
    let message = error.to_string();
    match error {
        ScriptInstanceError::Invalid(_) | ScriptInstanceError::NoOwnSecret(_) => {
            invalid_input(message)
        }
        ScriptInstanceError::SecretUnknown { input, name } => {
            input_secret_refusal(SecretTextReason::SecretUnknown, &input, &name)
        }
        ScriptInstanceError::SecretInvalid { input, name } => {
            input_secret_refusal(SecretTextReason::SecretInvalid, &input, &name)
        }
        ScriptInstanceError::NotFound => not_found(message),
        ScriptInstanceError::Storage(state) => state_error(state),
    }
}

// A script that is not in the directory, one whose header cannot be read or
// declares nothing, or a directory that could not be read.
fn header_error(error: HeaderSetupError) -> graphql_turbo::Error {
    let message = error.to_string();
    match error {
        HeaderSetupError::Instance(error) => instance_error(error),
        HeaderSetupError::Storage(state) => state_error(state),
        HeaderSetupError::Script(ListingError::NotFound(_)) => not_found(message),
        HeaderSetupError::Script(ListingError::Io(_)) => {
            graphql_error(RefusalCode::Internal, message)
        }
        HeaderSetupError::Script(ListingError::Manifest(_) | ListingError::Validation(_))
        | HeaderSetupError::NothingDeclared => {
            graphql_error(RefusalCode::ScriptHeaderInvalid, message)
        }
    }
}

// A test the settings refuse is a conflict, one that cannot run here or
// could not be set up is a fault, and one past the limit of runs is busy.
fn script_test_error(error: ScriptTestError) -> graphql_turbo::Error {
    let message = error.to_string();
    match error {
        ScriptTestError::NotFound => not_found(message),
        ScriptTestError::Setup(_) => graphql_error(RefusalCode::Internal, message),
        ScriptTestError::Refused(refusal) => refusal_error(refusal),
        ScriptTestError::Unavailable(_) => graphql_error(RefusalCode::Internal, message),
        ScriptTestError::Busy => graphql_error(RefusalCode::ScriptTestBusy, message),
    }
}

// The rerun's preconditions on the job and its scripts.
fn rerun_refused(message: &'static str) -> graphql_turbo::Error {
    graphql_error(RefusalCode::Conflict, message)
}

fn rerun_not_started(error: RerunRefused) -> graphql_turbo::Error {
    let code = match error {
        RerunRefused::Stopping => RefusalCode::Conflict,
    };
    graphql_error(code, error.to_string())
}

// The messages carry names only, never a secret's value.
fn secret_error(error: SecretError) -> graphql_turbo::Error {
    let message = error.to_string();
    match error {
        SecretError::Invalid(_) => graphql_error(RefusalCode::InvalidInput, message),
        SecretError::NameTaken => graphql_error(RefusalCode::NameTaken, message),
        SecretError::InUse(_) => graphql_error(RefusalCode::SecretInUse, message),
        SecretError::NotFound => graphql_error(RefusalCode::NotFound, message),
        SecretError::Storage(state) => graphql_error(state_code(&state), message),
    }
}

async fn view(ctx: &Context<'_>, instance: ScriptInstance) -> ScriptInstanceGql {
    directory_view(ctx).await.instance(instance)
}

#[derive(Default)]
pub struct PostProcessingMutation;

// Why the script settings were not saved.
enum SaveSettingsError {
    RequiredSandboxOff,
    State(weaver_server_core::StateError),
}

impl From<weaver_server_core::StateError> for SaveSettingsError {
    fn from(error: weaver_server_core::StateError) -> Self {
        Self::State(error)
    }
}

fn script_folder_error(error: ConfinementPathError) -> graphql_turbo::Error {
    match error {
        ConfinementPathError::InsideState => {
            graphql_error(RefusalCode::ScriptFolderInsideState, error.to_string())
        }
        ConfinementPathError::TooMany
        | ConfinementPathError::TooLong
        | ConfinementPathError::NotAbsolute
        | ConfinementPathError::HoldsState => invalid_input(error.to_string()),
    }
}

// Saves a directory `normalize_script_directory` passed as the source of
// scripts, and says whether it was another one until now.
pub(crate) async fn save_script_directory(
    ctx: &Context<'_>,
    script_directory: PathBuf,
) -> Result<(PostProcessingSettingsGql, bool)> {
    let db = ctx.data::<Database>()?.clone();
    let saved_directory = script_directory.clone();
    let (settings, script_directory, confinement_paths, changed) = spawn_blocking_with(
        move || {
            let changed = db.replace_post_processing_script_directory(&saved_directory)?;
            Ok::<_, weaver_server_core::StateError>((
                db.post_processing_settings()?,
                db.post_processing_script_directory()?,
                db.confinement_paths()?,
                changed,
            ))
        },
        state_error,
    )
    .await?;
    if changed {
        ctx.data::<PostProcessingExecutor>()?
            .set_script_directory(script_directory.clone());
    }
    Ok((
        PostProcessingSettingsGql::from_settings(
            settings,
            script_directory.to_string_lossy(),
            &confinement_paths,
            strict_security_enabled(),
        ),
        changed,
    ))
}

/// Why a script job was not made.
pub(crate) enum StoreInstanceError {
    /// The script is not in the directory, or cannot be read there.
    Script(ListingError),
    Instance(ScriptInstanceError),
}

impl From<StoreInstanceError> for graphql_turbo::Error {
    fn from(error: StoreInstanceError) -> Self {
        match error {
            StoreInstanceError::Script(error) => listing_error(error),
            StoreInstanceError::Instance(error) => instance_error(error),
        }
    }
}

// Makes a script job of a script that is in `directory`, the scripts
// directory in force.
pub(crate) fn store_script_instance(
    db: &Database,
    directory: &std::path::Path,
    draft: ScriptInstanceDraft,
) -> std::result::Result<ScriptInstance, StoreInstanceError> {
    resolve_script(directory, &draft.script).map_err(StoreInstanceError::Script)?;
    db.create_script_instance(draft)
        .map_err(StoreInstanceError::Instance)
}

#[Object]
impl PostProcessingMutation {
    #[graphql(guard = "FreshAdminGuard")]
    async fn set_post_processing_settings(
        &self,
        ctx: &Context<'_>,
        input: PostProcessingSettingsInput,
    ) -> Result<PostProcessingSettingsGql> {
        require_scripts_offered(ctx.data::<Database>()?)?;
        let PostProcessingSettingsInput {
            event_script_timeout_seconds,
            file_downloaded_event_interval,
            script_output_runs_per_job,
            script_output_failed_runs_per_job,
            execution_enabled,
            concurrency,
            termination_grace_seconds,
            python_interpreter,
            powershell_interpreter,
            batch_interpreter,
            go_interpreter,
            unacceptable_extensions,
            global_scripts_run,
            confine_scripts,
            require_confinement,
            confinement_paths,
        } = input;
        if unacceptable_extensions.is_null() {
            return Err(invalid_input(
                "unacceptableExtensions must be omitted or a list, not null",
            ));
        }
        // Refused here as well as at run time: an operator who turns the switch
        // on under strict security should be told immediately, not discover it
        // in a job log later.
        if execution_enabled && strict_security_enabled() {
            return Err(graphql_error(
                RefusalCode::StrictSecurity,
                "WEAVER_STRICT_SECURITY=1 refuses post-processing script execution",
            ));
        }
        let db = ctx.data::<Database>()?.clone();
        let confinement_paths = match confinement_paths {
            Some(paths) => {
                let state: Vec<PathBuf> = [PathBuf::from(
                    &ctx.data::<SharedConfig>()?.read().await.data_dir,
                )]
                .into_iter()
                .chain(db.script_confinement().config_dir().map(PathBuf::from))
                .collect();
                Some(
                    spawn_blocking_with(
                        move || validate_operator_paths(paths, &state),
                        script_folder_error,
                    )
                    .await?,
                )
            }
            None => None,
        };
        let (settings, script_directory, confinement_paths) = spawn_blocking_with(
            move || {
                let (unacceptable_extensions, preserve_extensions) = match unacceptable_extensions {
                    graphql_turbo::MaybeUndefined::Undefined => (Vec::new(), true),
                    graphql_turbo::MaybeUndefined::Value(extensions) => (extensions, false),
                    graphql_turbo::MaybeUndefined::Null => unreachable!("checked before worker"),
                };
                let current = db.post_processing_settings()?;
                let mut event_scripts = current.event_scripts;
                if let Some(value) = event_script_timeout_seconds {
                    event_scripts.event_script_timeout_seconds = value;
                }
                if let Some(value) = file_downloaded_event_interval {
                    event_scripts.file_downloaded_event_interval = value;
                }
                if let Some(value) = script_output_runs_per_job {
                    event_scripts.script_output_runs_per_job = value;
                }
                if let Some(value) = script_output_failed_runs_per_job {
                    event_scripts.script_output_failed_runs_per_job = value;
                }
                let settings = PostProcessingSettings {
                    event_scripts,
                    execution_enabled,
                    concurrency,
                    termination_grace_seconds,
                    python_interpreter,
                    powershell_interpreter,
                    batch_interpreter,
                    go_interpreter,
                    unacceptable_extensions,
                    // Saved on its own (`set_unwanted_extension_action`); the
                    // save keeps the stored one.
                    unwanted_extension_action: current.unwanted_extension_action,
                    global_scripts_run: global_scripts_run
                        .map(Into::into)
                        .unwrap_or(current.global_scripts_run),
                    confine_scripts: confine_scripts.unwrap_or(current.confine_scripts),
                    require_confinement: require_confinement.unwrap_or(current.require_confinement),
                };
                if settings.require_confinement && !settings.confine_scripts {
                    return Err(SaveSettingsError::RequiredSandboxOff);
                }
                let settings =
                    db.save_script_settings(settings, preserve_extensions, confinement_paths)?;
                Ok((
                    settings,
                    db.post_processing_script_directory()?,
                    db.confinement_paths()?,
                ))
            },
            |error| match error {
                SaveSettingsError::RequiredSandboxOff => graphql_error(
                    RefusalCode::SandboxRequiredButOff,
                    "requireConfinement cannot be on while confineScripts is off",
                ),
                SaveSettingsError::State(error) => state_error(error),
            },
        )
        .await?;
        Ok(PostProcessingSettingsGql::from_settings(
            settings,
            script_directory.to_string_lossy(),
            &confinement_paths,
            strict_security_enabled(),
        ))
    }

    /// Replace the unwanted extension list and nothing else. An empty list
    /// turns the check off. Returns the list as saved, normalized.
    #[graphql(guard = "AdminGuard")]
    async fn set_unacceptable_extensions(
        &self,
        ctx: &Context<'_>,
        extensions: Vec<String>,
    ) -> Result<Vec<String>> {
        let db = ctx.data::<Database>()?.clone();
        let settings = spawn_blocking_with(
            move || db.save_unacceptable_extensions(extensions),
            state_error,
        )
        .await?;
        Ok(settings.unacceptable_extensions)
    }

    /// Choose what a download holding a file with an unwanted extension
    /// comes to, and nothing else. Returns the choice as saved.
    #[graphql(guard = "AdminGuard")]
    async fn set_unwanted_extension_action(
        &self,
        ctx: &Context<'_>,
        action: UnwantedExtensionActionGql,
    ) -> Result<UnwantedExtensionActionGql> {
        let db = ctx.data::<Database>()?.clone();
        let settings = spawn_blocking_with(
            move || db.save_unwanted_extension_action(action.into()),
            state_error,
        )
        .await?;
        Ok(settings.unwanted_extension_action.into())
    }

    /// Select the sole live source of scripts. Changing it turns every
    /// script job off, because a name in the new directory is not the script
    /// that was wired up. What was saved in them is kept, and script files
    /// are never touched.
    #[graphql(guard = "FreshAdminGuard")]
    async fn set_post_processing_script_directory(
        &self,
        ctx: &Context<'_>,
        directory: String,
    ) -> Result<PostProcessingSettingsGql> {
        let db = ctx.data::<Database>()?.clone();
        require_scripts_offered(&db)?;
        let requested = directory.trim().to_owned();
        let saved = blocking({
            let db = db.clone();
            move || db.post_processing_script_directory().map_err(state_error)
        })
        .await?;
        weaver_server_core::settings::folders::take_folder_here(&requested, saved.to_str())
            .map_err(|refused| invalid_input(refused.to_string()))?;
        let requested = PathBuf::from(requested);
        // A path that is not absolute, or not a directory, is the caller's; one
        // that could not be created or listed is a fault.
        let script_directory = spawn_blocking_with(
            move || normalize_script_directory(&requested),
            |error| {
                let message = error.to_string();
                match error {
                    ScriptDirectoryError::RelativePath | ScriptDirectoryError::NotDirectory(_) => {
                        invalid_input(message)
                    }
                    ScriptDirectoryError::Io(_) => graphql_error(RefusalCode::Internal, message),
                }
            },
        )
        .await?;

        save_script_directory(ctx, script_directory)
            .await
            .map(|(settings, _)| settings)
    }

    /// Wire a script to one trigger. The script has to be in the scripts
    /// directory; what its header declares is not checked, because any script
    /// may be given any trigger and any inputs.
    #[graphql(guard = "FreshAdminGuard")]
    async fn create_script_instance(
        &self,
        ctx: &Context<'_>,
        input: ScriptInstanceInput,
    ) -> Result<ScriptInstanceGql> {
        require_scripts_offered(ctx.data::<Database>()?)?;
        let draft = input
            .into_draft()
            .map_err(|fault| invalid_input(fault.to_string()))?;
        let db = ctx.data::<Database>()?.clone();
        require_script(ctx, &draft.script).await?;
        let instance =
            blocking(move || db.create_script_instance(draft).map_err(instance_error)).await?;
        Ok(view(ctx, instance).await)
    }

    /// Keep a value encrypted under a name, for script inputs, webhooks, search
    /// sources, RSS feeds, DNS server lists and the IP filter to link. The value
    /// can be replaced but never read back. Adding one changes nothing already saved, so it asks for no recent
    /// password check; changing or removing one does.
    #[graphql(guard = "AdminGuard")]
    async fn create_secret(
        &self,
        ctx: &Context<'_>,
        name: String,
        value: String,
    ) -> Result<SecretGql> {
        let db = ctx.data::<Database>()?.clone();
        spawn_blocking_with(move || db.create_secret(&name, &value), secret_error)
            .await
            .map(Into::into)
    }

    /// Rename a secret, replace its value, or both. Whatever links it follows
    /// along: the next run, delivery, search, poll, lookup or download of the IP
    /// filter is handed the new value.
    #[graphql(guard = "FreshAdminGuard")]
    async fn update_secret(
        &self,
        ctx: &Context<'_>,
        id: String,
        name: Option<String>,
        value: Option<String>,
    ) -> Result<SecretGql> {
        let db = ctx.data::<Database>()?.clone();
        let replaced = value.is_some();
        let secret = spawn_blocking_with(
            move || db.update_secret(&id, name.as_deref(), value.as_deref()),
            secret_error,
        )
        .await?;
        // The routes hold each DNS server's path as it was filled when they
        // were loaded.
        let resolves = |secret_use: &SecretUse| secret_use.kind == SecretUseKind::DnsServerList;
        if replaced
            && secret.uses.iter().any(resolves)
            && let Some(runtime) = ctx
                .data_opt::<SchedulerHandle>()
                .and_then(SchedulerHandle::proxy_runtime)
        {
            let _guard = runtime.mutations.lock().await;
            weaver_server_api_shared::routes::refresh(ctx).await?;
        }
        Ok(secret.into())
    }

    /// Remove a secret. Refused while a script job, a webhook, a search source,
    /// an RSS feed, a DNS server list or the IP filter links it.
    #[graphql(guard = "FreshAdminGuard")]
    async fn delete_secret(&self, ctx: &Context<'_>, id: String) -> Result<bool> {
        let db = ctx.data::<Database>()?.clone();
        spawn_blocking_with(move || db.delete_secret(&id), secret_error)
            .await
            .map(|()| true)
    }

    /// Replace everything saved in a script job. Each input is sent as a value,
    /// as the secret it links, or as a secret of the script job's own; one of
    /// those sent without a value keeps the secret already saved under that
    /// name. A schedule left out keeps the saved one; a script job that no
    /// longer runs on a schedule loses its run times.
    #[graphql(guard = "FreshAdminGuard")]
    async fn update_script_instance(
        &self,
        ctx: &Context<'_>,
        id: String,
        input: ScriptInstanceInput,
    ) -> Result<ScriptInstanceGql> {
        require_scripts_offered(ctx.data::<Database>()?)?;
        let keep_schedule = input.schedule.is_none();
        let mut draft = input
            .into_draft()
            .map_err(|fault| invalid_input(fault.to_string()))?;
        let db = ctx.data::<Database>()?.clone();
        let existing = blocking({
            let (db, id) = (db.clone(), id.clone());
            move || db.script_instance(&id).map_err(state_error)
        })
        .await?
        .ok_or_else(|| not_found("script job does not exist"))?;
        if keep_schedule && draft.trigger == InstanceTrigger::Schedule {
            draft.schedule = existing.schedule;
        }
        if existing.script != draft.script {
            require_script(ctx, &draft.script).await?;
        }
        let instance = blocking(move || {
            db.update_script_instance(&id, draft)
                .map_err(instance_error)
        })
        .await?;
        Ok(view(ctx, instance).await)
    }

    /// Remove a script job. False when there was no such script job.
    #[graphql(guard = "FreshAdminGuard")]
    async fn delete_script_instance(&self, ctx: &Context<'_>, id: String) -> Result<bool> {
        let db = ctx.data::<Database>()?.clone();
        spawn_blocking_with(move || db.delete_script_instance(&id), state_error).await
    }

    /// Put the script jobs of one trigger in the order given. They keep the
    /// places they hold among the others, and any that are not named follow
    /// the ones that are.
    #[graphql(guard = "FreshAdminGuard")]
    async fn reorder_script_instances(
        &self,
        ctx: &Context<'_>,
        trigger: ScriptKindGql,
        ids: Vec<String>,
    ) -> Result<Vec<ScriptInstanceGql>> {
        require_scripts_offered(ctx.data::<Database>()?)?;
        let db = ctx.data::<Database>()?.clone();
        let instances = blocking(move || {
            let all = db.script_instances().map_err(state_error)?;
            let in_group =
                |instance: &ScriptInstance| ScriptKindGql::from(instance.trigger.kind()) == trigger;
            let mut named = std::collections::BTreeSet::new();
            for id in &ids {
                if !all
                    .iter()
                    .any(|instance| &instance.id == id && in_group(instance))
                {
                    return Err(invalid_input(format!(
                        "'{id}' is not a script job with that trigger"
                    )));
                }
                if !named.insert(id.as_str()) {
                    return Err(invalid_input(format!("'{id}' is named more than once")));
                }
            }
            let mut group = ids.iter().cloned().chain(
                all.iter()
                    .filter(|instance| in_group(instance) && !named.contains(instance.id.as_str()))
                    .map(|instance| instance.id.clone()),
            );
            let order = all
                .iter()
                .map(|instance| {
                    if in_group(instance) {
                        group.next().expect("one id for each place in the group")
                    } else {
                        instance.id.clone()
                    }
                })
                .collect::<Vec<_>>();
            db.reorder_script_instances(&order).map_err(state_error)?;
            db.script_instances().map_err(state_error)
        })
        .await?;
        let directory = directory_view(ctx).await;
        Ok(instances
            .into_iter()
            .map(|instance| directory.instance(instance))
            .collect())
    }

    /// Create every script job a script's header asks for and does not have
    /// yet: one per declared trigger, filled from the header, a new schedule
    /// script job carrying every declared run time. Returns the script jobs it
    /// added. After this the header is not read again.
    #[graphql(guard = "FreshAdminGuard")]
    async fn set_up_script_from_header(
        &self,
        ctx: &Context<'_>,
        script: String,
    ) -> Result<Vec<ScriptInstanceGql>> {
        require_scripts_offered(ctx.data::<Database>()?)?;
        let script = parse_script_name(script)?;
        let db = ctx.data::<Database>()?.clone();
        let setup =
            blocking(move || db.set_up_script_from_header(&script).map_err(header_error)).await?;
        let directory = directory_view(ctx).await;
        Ok(setup
            .instances
            .into_iter()
            .map(|instance| directory.instance(instance))
            .collect())
    }

    /// Bring one script job's inputs back in line with its script's header:
    /// every declared input, at the value already saved or else its default,
    /// and nothing the header no longer declares.
    #[graphql(guard = "FreshAdminGuard")]
    async fn reapply_script_header(
        &self,
        ctx: &Context<'_>,
        id: String,
    ) -> Result<ScriptInstanceGql> {
        require_scripts_offered(ctx.data::<Database>()?)?;
        let db = ctx.data::<Database>()?.clone();
        let instance =
            blocking(move || db.reapply_script_header(&id).map_err(header_error)).await?;
        Ok(view(ctx, instance).await)
    }

    /// Run a script job once against made-up inputs: a download that does not
    /// exist, in a scratch directory that is removed afterwards. The script job
    /// supplies the script, the trigger and its saved inputs. Commands the
    /// script prints are reported and never applied. Read the run again with
    /// `scriptTestRun`.
    #[graphql(guard = "AdminGuard")]
    async fn test_script_instance(
        &self,
        ctx: &Context<'_>,
        id: String,
    ) -> Result<ScriptTestRunGql> {
        start_script_test(
            ctx.data::<Database>()?,
            ctx.data::<SharedConfig>()?,
            id,
            None,
        )
        .await
        .map(Into::into)
        .map_err(script_test_error)
    }

    /// Stop a running test. False when there is no such run or it has ended.
    #[graphql(guard = "AdminGuard")]
    async fn cancel_script_test(&self, ctx: &Context<'_>, id: String) -> Result<bool> {
        Ok(ctx.data::<Database>()?.cancel_script_test(&id))
    }

    /// What the calling run may ask weaver to do for it. Only for a running
    /// script that calls with the token its run was handed as
    /// `WEAVER_RUN_TOKEN`; an error for anyone else, and once that run has
    /// ended.
    async fn script_run(
        &self,
        ctx: &Context<'_>,
    ) -> Result<crate::post_processing::script_run::ScriptRunActionsGql> {
        use crate::post_processing::script_run::{ScriptRunActionsGql, calling_run};
        Ok(ScriptRunActionsGql(calling_run(ctx)?))
    }

    /// Run the job's post-processing script jobs again against its retained
    /// output directory.
    #[graphql(guard = "ControlGuard")]
    async fn rerun_post_processing(&self, ctx: &Context<'_>, job_id: u64) -> Result<bool> {
        require_scripts_offered(ctx.data::<Database>()?)?;
        let db = ctx.data::<Database>()?.clone();
        let executor = ctx.data::<PostProcessingExecutor>()?.clone();
        let db_for_load = db.clone();
        let history = spawn_blocking_with(move || db_for_load.get_job_history(job_id), state_error)
            .await?
            .ok_or_else(|| {
                rerun_refused("post-processing reruns require a terminal history job")
            })?;
        let metadata = history.metadata.to_vec();
        let admission = executor
            .admit_job_scripts(history.category.as_deref())
            .map_err(state_error)?
            .ok_or_else(|| rerun_refused("post-processing script execution is disabled"))?;
        if !admission.has_enabled_entries() {
            return Err(rerun_refused(
                "no post-processing scripts are configured for this job",
            ));
        }
        let output_dir = history
            .output_dir
            .as_deref()
            .ok_or_else(|| rerun_refused("terminal job has no retained output directory"))?;
        let working_directory = PathBuf::from(output_dir);
        let directory_kind = DirectoryKind::of(&Location::from_text(output_dir));
        let (data_dir, intermediate_dir, complete_dir) = {
            let config = ctx.data::<SharedConfig>()?.read().await;
            (
                PathBuf::from(&config.data_dir),
                PathBuf::from(config.intermediate_dir()),
                PathBuf::from(config.complete_dir()),
            )
        };
        let context = JobExecutionContext {
            job_id,
            name: history.name.clone(),
            nzb_filename: format!("{}.nzb", history.name),
            category: history.category.clone(),
            group: None,
            source_url: None,
            working_directory: working_directory.clone(),
            final_directory: working_directory,
            pipeline_outcome: PipelineOutcome::Succeeded,
            par_status: 0,
            unpack_status: 0,
            compatibility: CompatibilityFacts {
                total_bytes: history.total_bytes,
                downloaded_bytes: history.downloaded_bytes,
                health_milli: history.health,
                critical_health_milli: 0,
                password: None,
                failure_message: history.error_message.clone(),
                data_dir: Some(data_dir),
                intermediate_dir: Some(intermediate_dir),
                complete_dir: Some(complete_dir),
                temp_dir: Some(std::env::temp_dir()),
                app_dir: std::env::current_exe()
                    .ok()
                    .and_then(|path| path.parent().map(PathBuf::from)),
                previous_script_status: Default::default(),
                tags: Vec::new(),
                parameters: metadata,
                marked_bad: false,
                final_directory_override: None,
                directory_kind,
            },
        };
        executor
            .start_rerun(job_id, admission, context)
            .map_err(rerun_not_started)?;
        Ok(true)
    }

    #[graphql(guard = "ControlGuard")]
    async fn cancel_job_post_processing(&self, ctx: &Context<'_>, job_id: u64) -> Result<bool> {
        // A job can have scripts nothing waits for and a pass still to stop,
        // so stopping the first does not answer for the second.
        let background = ctx.data::<Database>()?.cancel_background_scripts(job_id);
        if ctx.data::<PostProcessingExecutor>()?.cancel_job(job_id) {
            return Ok(true);
        }
        let pass = ctx
            .data::<SchedulerHandle>()?
            .cancel_post_processing(JobId(job_id))
            .await;
        if !background {
            pass.map_err(scheduler_error)?;
        }
        Ok(true)
    }
}

#[cfg(test)]
mod code_tests {
    use super::*;
    use weaver_server_core::post_processing::manifest::ManifestError;
    use weaver_server_core::post_processing::offer::ExecutionRefusal;

    fn code_of(error: &graphql_turbo::Error) -> Option<graphql_turbo::Value> {
        error.extensions().get("code").cloned()
    }

    fn assert_code(error: graphql_turbo::Error, message: &str, code: &str) {
        assert_eq!(error.message, message);
        assert_eq!(code_of(&error), Some(graphql_turbo::Value::from(code)));
    }

    #[test]
    fn each_listing_failure_carries_the_code_of_its_kind() {
        let cases = [
            (ListingError::NotFound("a.sh".into()), "NOT_FOUND"),
            (
                ListingError::Manifest(ManifestError::InvalidJson),
                "SCRIPT_HEADER_INVALID",
            ),
            (ListingError::Io(std::io::Error::other("gone")), "INTERNAL"),
        ];
        for (error, code) in cases {
            let message = error.to_string();
            assert_code(listing_error(error), &message, code);
        }
    }

    #[test]
    fn each_header_failure_carries_the_code_of_its_kind() {
        let cases = [
            (
                HeaderSetupError::Script(ListingError::NotFound("a.sh".into())),
                "NOT_FOUND",
            ),
            (
                HeaderSetupError::Script(ListingError::Manifest(ManifestError::InvalidShape)),
                "SCRIPT_HEADER_INVALID",
            ),
            (
                HeaderSetupError::Script(ListingError::Io(std::io::Error::other("gone"))),
                "INTERNAL",
            ),
            (HeaderSetupError::NothingDeclared, "SCRIPT_HEADER_INVALID"),
            (
                HeaderSetupError::Instance(ScriptInstanceError::NotFound),
                "NOT_FOUND",
            ),
        ];
        for (error, code) in cases {
            let message = error.to_string();
            assert_code(header_error(error), &message, code);
        }
    }

    #[test]
    fn a_rerun_refused_while_stopping_is_a_conflict() {
        let error = RerunRefused::Stopping;
        assert_code(rerun_not_started(error), &error.to_string(), "CONFLICT");
    }

    #[test]
    fn each_script_test_failure_carries_the_code_of_its_kind() {
        let cases = [
            (ScriptTestError::NotFound, "NOT_FOUND"),
            (ScriptTestError::Setup("no room".into()), "INTERNAL"),
            (
                ScriptTestError::Refused(ExecutionRefusal::Disabled),
                "CONFLICT",
            ),
            (
                ScriptTestError::Refused(ExecutionRefusal::StrictSecurity),
                "CONFLICT",
            ),
            (
                ScriptTestError::Refused(ExecutionRefusal::NotOfferedOnPlatform),
                "SCRIPTS_NOT_OFFERED",
            ),
            (
                ScriptTestError::Unavailable(ListingError::NotFound("no shell".into())),
                "INTERNAL",
            ),
            (ScriptTestError::Busy, "SCRIPT_TEST_BUSY"),
        ];
        for (error, code) in cases {
            let message = error.to_string();
            assert_code(script_test_error(error), &message, code);
        }
    }
}
