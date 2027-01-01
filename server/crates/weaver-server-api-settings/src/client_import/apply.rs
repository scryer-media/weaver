// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::collections::BTreeSet;
use std::mem::take;
use std::path::{Path, PathBuf};

use graphql_turbo::{Context, Guard, MaybeUndefined, Result};
use weaver_server_core::Database;
use weaver_server_core::post_processing::instances::{
    InstanceTrigger, PostProcessingInstancesQueries, ScriptInstanceDraft, ScriptInstanceError,
};
use weaver_server_core::post_processing::listing::{ListingError, resolve_script};
use weaver_server_core::post_processing::model::{QueueEvent, ScriptName};
use weaver_server_core::post_processing::settings::{
    PostProcessingSettingsQueries, normalize_script_directory,
};
use weaver_server_core::settings::service::SETTINGS_MUTATION_GUARD;
use weaver_server_core::settings::{
    Leaf, SeedingAction, SeedingGoalMode, SeedingPolicy, SharedConfig, TorrentConfig,
    TorrentEncryption, TorrentLimit,
};
use weaver_server_import::{
    EncryptionMode, ImportedLimits, ImportedScript, ImportedServer, ImportedValue, Limit,
    LimitAction, LimitMatch, ScriptTrigger, TlsMode,
};

use super::home::HomeFolder;
use super::read::{ConfigCategory, ConfigFolder, ReadConfig, TorrentChange, read_config};
use super::saved_folders::SavedFolders;
use super::schedules::{Covered, NamedJobs, ServerIds, new_entries, run_scripts, save_jobs};
use super::script_names::ScriptNames;
use super::types::{
    ClientConfigApplied, ClientConfigInput, ImportFolderKind, ImportRefusalCode, ImportSection,
    ImportSectionResult,
};
use crate::categories::mutation::{CategoryAddition, add_named_categories};
use crate::post_processing::mutation::{
    StoreInstanceError, save_script_directory, store_script_instance,
};
use crate::settings::mutation::{add_schedules, save_general_settings};
use weaver_server_api_core::auth::FreshAdminGuard;
use weaver_server_api_core::observability::{
    spawn_blocking_with, state_error, with_timed_config_read,
};
use weaver_server_api_shared::bandwidth::save_bandwidth;
use weaver_server_api_shared::servers::{ServerAddition, ServerIdentity, add_untested_servers};
use weaver_server_api_types::servers::types::ServerInput;
use weaver_server_api_types::settings::types::{
    GeneralSettingsInput, LeafInput, LeafStateGql, SeedingPolicyInput, TorrentSettingsInput,
    WatchFolderSettingsInput,
};

pub(super) async fn apply(
    ctx: &Context<'_>,
    input: ClientConfigInput,
    sections: &[ImportSection],
) -> Result<ClientConfigApplied> {
    let mut read = read_config(HomeFolder::of_request(ctx), input, Ok).await?;
    let sections: BTreeSet<ImportSection> = sections.iter().copied().collect();
    // What scripts are and where they come from is changed only soon after
    // signing in. That is asked before anything is saved.
    let scripts = sections.contains(&ImportSection::Scripts) && !read.scripts.is_empty();
    let scheduled = sections.contains(&ImportSection::Schedules) && run_scripts(&read.schedules);
    let folder = sections.contains(&ImportSection::Folders) && read.scripts_folder().is_some();
    if scripts || scheduled || folder {
        FreshAdminGuard.check(ctx).await?;
    }
    let mut results = Vec::with_capacity(sections.len());
    // Each section is named once, so each part is taken once.
    for section in sections {
        results.push(match section {
            ImportSection::Servers => save_servers(ctx, take(&mut read.servers)).await?,
            ImportSection::Folders => save_folders(ctx, take(&mut read.folders)).await?,
            ImportSection::Categories => save_categories(ctx, take(&mut read.categories)).await?,
            ImportSection::Limits => save_limits(ctx, read.limits).await?,
            ImportSection::Schedules => save_schedules(ctx, &mut read).await?,
            ImportSection::Scripts => save_scripts(ctx, &mut read).await?,
            ImportSection::TorrentSettings => {
                save_torrent_settings(ctx, take(&mut read.torrent)).await?
            }
        });
    }
    Ok(ClientConfigApplied { sections: results })
}

async fn save_servers(
    ctx: &Context<'_>,
    servers: Vec<ImportedServer>,
) -> Result<ImportSectionResult> {
    let mut result = ImportSectionResult::new(ImportSection::Servers);
    let mut hosts = Vec::with_capacity(servers.len());
    let mut inputs = Vec::with_capacity(servers.len());
    for server in servers {
        let host = server.host.clone();
        match server_input(server) {
            Some(input) => {
                hosts.push(host);
                inputs.push(input);
            }
            None => result.refuse(host, ImportRefusalCode::ServerNotValid),
        }
    }
    if inputs.is_empty() {
        return Ok(result);
    }
    for (host, outcome) in hosts
        .into_iter()
        .zip(add_untested_servers(ctx, inputs).await?)
    {
        match outcome {
            ServerAddition::Added => result.applied += 1,
            ServerAddition::AlreadySaved => result.already_saved += 1,
            ServerAddition::Refused => result.refuse(host, ImportRefusalCode::ServerNotValid),
        }
    }
    Ok(result)
}

// `None` when a number is past what a server can have.
fn server_input(server: ImportedServer) -> Option<ServerInput> {
    Some(ServerInput {
        routing: None,
        route: None,
        posting_routing: MaybeUndefined::Undefined,
        posting_route: MaybeUndefined::Undefined,
        host: server.host,
        port: server.port,
        tls: match server.tls {
            TlsMode::Off => false,
            TlsMode::On(_) => true,
        },
        username: server.user_name,
        password: server.password.map(|password| password.expose().to_owned()),
        connections: u16::try_from(server.connections).ok()?,
        active: server.enabled,
        priority: u16::try_from(server.priority).ok()?,
        backfill: false,
        retention_days: server.retention_days.unwrap_or(0),
        max_download_speed: None,
        download_quota: None,
        tls_ca_cert: None,
        tls_name_mismatch_certificate_der_base64: None,
        posting_allowed: None,
    })
}

async fn save_folders(
    ctx: &Context<'_>,
    mut folders: Vec<ConfigFolder>,
) -> Result<ImportSectionResult> {
    let mut result = ImportSectionResult::new(ImportSection::Folders);
    let mut scripts = None;
    let held = SETTINGS_MUTATION_GUARD.lock().await;
    let saved = with_timed_config_read(
        ctx.data::<SharedConfig>()?,
        "client_import.folders.saved",
        SavedFolders::of,
    )
    .await;
    let db = ctx.data::<Database>()?.clone();
    let (saved, folders) = spawn_blocking_with(
        move || {
            saved.mark(&db, &mut folders)?;
            Ok::<_, graphql_turbo::Error>((saved, folders))
        },
        |error| error,
    )
    .await?;
    let mut input = GeneralSettingsInput::default();
    let mut watch_path = MaybeUndefined::Undefined;
    for ConfigFolder { kind, at } in folders {
        if let Some(code) = at.state.refusal() {
            result.refuse(at.into_here(), code);
            continue;
        }
        let (saved, update) = match kind {
            ImportFolderKind::Complete => (&saved.complete, &mut input.complete_dir),
            ImportFolderKind::Incomplete => (&saved.incomplete, &mut input.intermediate_dir),
            ImportFolderKind::Watch => (&saved.watch, &mut watch_path),
            ImportFolderKind::Scripts => {
                if scripts.is_none() {
                    scripts = Some(at.into_here());
                } else {
                    result.refuse(at.into_here(), ImportRefusalCode::OneScriptsFolder);
                }
                continue;
            }
        };
        // One that holds another folder is refused above.
        if saved.is_some() {
            result.already_saved += 1;
        } else {
            *update = MaybeUndefined::Value(at.into_here());
            result.applied += 1;
        }
    }
    if !watch_path.is_undefined() {
        input.watch_folder = Some(WatchFolderSettingsInput {
            path: watch_path,
            ..Default::default()
        });
    }
    if result.applied > 0 {
        save_general_settings(ctx, &held, input).await?;
    }
    drop(held);
    if let Some(path) = scripts {
        save_scripts_folder(ctx, path, &mut result).await?;
    }
    Ok(result)
}

async fn save_scripts_folder(
    ctx: &Context<'_>,
    path: String,
    result: &mut ImportSectionResult,
) -> Result<()> {
    let folder = PathBuf::from(&path);
    let folder = spawn_blocking_with(
        move || Ok::<_, graphql_turbo::Error>(normalize_script_directory(&folder).ok()),
        |error| error,
    )
    .await?;
    let Some(folder) = folder else {
        result.refuse(path, ImportRefusalCode::FolderUnreadable);
        return Ok(());
    };
    let (_, changed) = save_script_directory(ctx, folder).await?;
    if changed {
        result.applied += 1;
    } else {
        result.already_saved += 1;
    }
    Ok(())
}

async fn save_categories(
    ctx: &Context<'_>,
    categories: Vec<ConfigCategory>,
) -> Result<ImportSectionResult> {
    let mut result = ImportSectionResult::new(ImportSection::Categories);
    if categories.is_empty() {
        return Ok(result);
    }
    let mut refusals = Vec::with_capacity(categories.len());
    let mut named = Vec::with_capacity(categories.len());
    for ConfigCategory { name, folder } in categories {
        let (folder, unusable) = match folder {
            Some(at) => match at.state.refusal() {
                Some(code) => (None, Some((at.into_here(), code))),
                None => (Some(at.into_here()), None),
            },
            None => (None, None),
        };
        refusals.push((name.clone(), unusable));
        named.push((name, folder));
    }
    for ((name, unusable), outcome) in refusals
        .into_iter()
        .zip(add_named_categories(ctx, named).await?)
    {
        match outcome {
            CategoryAddition::Added => {
                result.applied += 1;
                if let Some((path, code)) = unusable {
                    result.refuse(path, code);
                }
            }
            CategoryAddition::AddedWithoutFolder(path) => {
                result.applied += 1;
                result.refuse(path, ImportRefusalCode::FolderUnreadable);
            }
            CategoryAddition::AlreadySaved => result.already_saved += 1,
            CategoryAddition::NameRefused => {
                result.refuse(name, ImportRefusalCode::CategoryNameInvalid);
            }
        }
    }
    Ok(result)
}

async fn save_limits(ctx: &Context<'_>, limits: ImportedLimits) -> Result<ImportSectionResult> {
    let mut result = ImportSectionResult::new(ImportSection::Limits);
    let saved = with_timed_config_read(
        ctx.data::<SharedConfig>()?,
        "client_import.limits.saved",
        |config| config.bandwidth,
    )
    .await;
    for (limit, saved) in [
        (limits.download, saved.download_bps),
        (limits.upload, saved.upload_bps),
    ] {
        if limit.is_none() {
            continue;
        }
        if limit == saved {
            result.already_saved += 1;
        } else {
            result.applied += 1;
        }
    }
    if result.applied > 0 {
        save_bandwidth(ctx, |mut bandwidth| {
            bandwidth.download_bps = limits.download.or(bandwidth.download_bps);
            bandwidth.upload_bps = limits.upload.or(bandwidth.upload_bps);
            bandwidth
        })
        .await?;
    }
    Ok(result)
}

async fn save_schedules(ctx: &Context<'_>, read: &mut ReadConfig) -> Result<ImportSectionResult> {
    let mut result = ImportSectionResult::new(ImportSection::Schedules);
    let mut schedules = take(&mut read.schedules);
    if schedules.is_empty() {
        return Ok(result);
    }
    // The servers of this config are among these when they were saved first.
    let servers: ServerIds = with_timed_config_read(
        ctx.data::<SharedConfig>()?,
        "client_import.schedules.servers",
        |config| {
            config
                .servers
                .iter()
                .map(|server| (ServerIdentity::of(server), server.id))
                .collect()
        },
    )
    .await;
    add_schedules(ctx, |saved| {
        new_entries(
            &schedules,
            &read.server_identities,
            &servers,
            saved,
            &mut result,
        )
    })
    .await?;
    if !run_scripts(&schedules) {
        return Ok(result);
    }
    let db = ctx.data::<Database>()?.clone();
    let client = read.client;
    let mut scripts = take(&mut read.scripts);
    let (scripts, names, result) = spawn_blocking_with(
        move || {
            let directory = db.post_processing_script_directory().map_err(state_error)?;
            let saved = db.script_instances().map_err(state_error)?;
            let names = ScriptNames::resolve(client, &directory, &mut scripts, &mut schedules);
            save_jobs(
                &db,
                &directory,
                &schedules,
                &scripts,
                &names,
                &saved,
                &mut result,
            )?;
            Ok::<_, graphql_turbo::Error>((scripts, names, result))
        },
        |error| error,
    )
    .await?;
    read.scripts = scripts;
    read.script_names = Some(names);
    Ok(result)
}

async fn save_scripts(ctx: &Context<'_>, read: &mut ReadConfig) -> Result<ImportSectionResult> {
    let mut scripts = take(&mut read.scripts);
    if scripts.is_empty() {
        return Ok(ImportSectionResult::new(ImportSection::Scripts));
    }
    let client = read.client;
    let names = read.script_names.take();
    let db = ctx.data::<Database>()?.clone();
    spawn_blocking_with(
        move || {
            let directory = db.post_processing_script_directory().map_err(state_error)?;
            // Saving the schedules has named them already.
            let names = names
                .unwrap_or_else(|| ScriptNames::resolve(client, &directory, &mut scripts, &mut []));
            let jobs = NamedJobs::of(&db.script_instances().map_err(state_error)?);
            let mut result = ImportSectionResult::new(ImportSection::Scripts);
            for mut script in scripts {
                match jobs.cover(&script) {
                    Covered::Whole => {
                        result.already_saved += 1;
                        continue;
                    }
                    Covered::Schedule => script
                        .triggers
                        .retain(|trigger| *trigger != ScriptTrigger::Scheduler),
                    Covered::No => {}
                }
                match names.candidates(&script.file_name) {
                    Some(candidates) => result.refuse_ambiguous(script.file_name, candidates),
                    None => save_script(&db, &directory, script, &mut result)?,
                }
            }
            Ok(result)
        },
        |error| error,
    )
    .await
}

fn save_script(
    db: &Database,
    directory: &Path,
    script: ImportedScript,
    result: &mut ImportSectionResult,
) -> Result<()> {
    // A name no script can have is a script that is not there.
    let Ok(name) = ScriptName::new(script.file_name.as_str()) else {
        result.refuse(script.file_name, ImportRefusalCode::ScriptMissing);
        return Ok(());
    };
    let mut chosen = script
        .triggers
        .is_empty()
        .then_some(InstanceTrigger::PostProcessing);
    let mut unused = Vec::new();
    for trigger in script.triggers.iter().copied().map(weaver_trigger) {
        match trigger {
            Ok(trigger) if chosen.is_none() => chosen = Some(trigger),
            Ok(_) => unused.push(ImportRefusalCode::OneTriggerPerJob),
            Err(code) => unused.push(code),
        }
    }
    let Some(trigger) = chosen else {
        // A script that is not here is refused for that, whatever starts it.
        match resolve_script(directory, &name) {
            Ok(_) => {
                for code in unused {
                    result.refuse(script.file_name.as_str(), code);
                }
            }
            Err(error) => result.refuse(script.file_name, listing_refusal(&error)),
        }
        return Ok(());
    };
    match store_script_instance(db, directory, script_job(&script, name, trigger)) {
        Ok(_) => {
            result.applied += 1;
            for code in unused {
                result.refuse(script.file_name.as_str(), code);
            }
        }
        Err(error) => result.refuse(script.file_name, store_refusal(error)?),
    }
    Ok(())
}

/// Why a script job was refused, unless the fault is not the config's.
pub(super) fn store_refusal(error: StoreInstanceError) -> Result<ImportRefusalCode> {
    match error {
        StoreInstanceError::Script(error) => Ok(listing_refusal(&error)),
        StoreInstanceError::Instance(
            ScriptInstanceError::Invalid(_)
            | ScriptInstanceError::NoOwnSecret(_)
            | ScriptInstanceError::SecretUnknown { .. }
            | ScriptInstanceError::SecretInvalid { .. },
        ) => Ok(ImportRefusalCode::ScriptNotValid),
        error @ StoreInstanceError::Instance(
            ScriptInstanceError::NotFound | ScriptInstanceError::Storage(_),
        ) => Err(error.into()),
    }
}

fn listing_refusal(error: &ListingError) -> ImportRefusalCode {
    match error {
        ListingError::NotFound(_) => ImportRefusalCode::ScriptMissing,
        ListingError::Manifest(_) | ListingError::Validation(_) => {
            ImportRefusalCode::ScriptNotValid
        }
        ListingError::Io(_) => ImportRefusalCode::FolderUnreadable,
    }
}

pub(super) fn script_job(
    script: &ImportedScript,
    name: ScriptName,
    trigger: InstanceTrigger,
) -> ScriptInstanceDraft {
    let mut job = ScriptInstanceDraft::new(name, trigger)
        .named(script.file_name.as_str())
        .disabled();
    for option in &script.options {
        job = match &option.value {
            ImportedValue::Plain(value) => job.input(option.name.as_str(), value.as_str()),
            ImportedValue::Secret(value) => job.sealed_input(option.name.as_str(), value.expose()),
        };
    }
    // A job without categories runs for every one, as a client's default
    // script does.
    let every = script.is_default || script.categories.iter().any(|category| category == "*");
    if trigger.category_scoped() && !every {
        for category in &script.categories {
            job = job.category(category.as_str());
        }
    }
    job
}

// The trigger of a script job that stands for the same moment. A queue script
// runs on one event here, and a config names none.
fn weaver_trigger(
    trigger: ScriptTrigger,
) -> std::result::Result<InstanceTrigger, ImportRefusalCode> {
    match trigger {
        ScriptTrigger::PostProcessing => Ok(InstanceTrigger::PostProcessing),
        ScriptTrigger::Scan => Ok(InstanceTrigger::Scan),
        ScriptTrigger::Scheduler => Ok(InstanceTrigger::Schedule),
        ScriptTrigger::Feed => Ok(InstanceTrigger::Feed),
        ScriptTrigger::Queue => Err(ImportRefusalCode::QueueEventNotNamed),
        ScriptTrigger::TorrentAdded => Ok(InstanceTrigger::Queue(QueueEvent::TorrentAdded)),
        ScriptTrigger::TorrentFinished => Ok(InstanceTrigger::Queue(QueueEvent::TorrentDownloaded)),
    }
}

async fn save_torrent_settings(
    ctx: &Context<'_>,
    changes: Vec<TorrentChange>,
) -> Result<ImportSectionResult> {
    let mut result = ImportSectionResult::new(ImportSection::TorrentSettings);
    if changes.is_empty() {
        return Ok(result);
    }
    let held = SETTINGS_MUTATION_GUARD.lock().await;
    let (saved, saved_seeding) = with_timed_config_read(
        ctx.data::<SharedConfig>()?,
        "client_import.torrent_settings.saved",
        |config| {
            (
                config.torrent.clone(),
                config.seeding.unwrap_or_default().at_global(),
            )
        },
    )
    .await;
    let mut seeding = saved_seeding;
    let mut torrent = TorrentSettingsInput::default();
    for change in changes {
        match put(change, &saved, &mut seeding, &mut torrent) {
            Taken::Changed => result.applied += 1,
            Taken::Same => result.already_saved += 1,
            Taken::Refused(name, code) => result.refuse(name, code),
        }
    }
    if result.applied > 0 {
        let input = GeneralSettingsInput {
            seeding: if seeding == saved_seeding {
                MaybeUndefined::Undefined
            } else {
                MaybeUndefined::Value(seeding_input(seeding))
            },
            torrent: Some(torrent),
            ..Default::default()
        };
        save_general_settings(ctx, &held, input).await?;
    }
    Ok(result)
}

enum Taken {
    Changed,
    Same,
    Refused(String, ImportRefusalCode),
}

impl Taken {
    // `set` puts the value in the save when it is another one than is saved.
    fn when_new<T: PartialEq>(saved: T, value: T, set: impl FnOnce(T)) -> Self {
        if saved == value {
            return Self::Same;
        }
        set(value);
        Self::Changed
    }
}

// Puts one setting in the save, unless it is saved already.
fn put(
    change: TorrentChange,
    saved: &TorrentConfig,
    seeding: &mut SeedingPolicy,
    torrent: &mut TorrentSettingsInput,
) -> Taken {
    match change {
        TorrentChange::ListenPort(port) => {
            if saved.base_port_pinned && saved.base_port != port {
                return Taken::Refused(port.to_string(), ImportRefusalCode::ListenPortPinned);
            }
            Taken::when_new(saved.base_port, port, |port| torrent.base_port = Some(port))
        }
        TorrentChange::RatioLimit(limit) => {
            Taken::when_new(seeding.ratio_goal, goal(limit), |goal| {
                seeding.ratio_goal = goal;
            })
        }
        TorrentChange::SeedingMinutesLimit(limit) => {
            Taken::when_new(seeding.seed_time_goal_minutes, goal(limit), |goal| {
                seeding.seed_time_goal_minutes = goal;
            })
        }
        TorrentChange::InactiveSeedingMinutesLimit(limit) => {
            Taken::when_new(seeding.inactive_goal_minutes, goal(limit), |goal| {
                seeding.inactive_goal_minutes = goal;
            })
        }
        TorrentChange::LimitAction(action) => {
            let action = Leaf::Set(match action {
                LimitAction::Stop => SeedingAction::Stop,
                LimitAction::Remove => SeedingAction::Remove,
                LimitAction::RemoveWithContent => SeedingAction::RemoveWithData,
                LimitAction::SuperSeed => SeedingAction::SuperSeed,
            });
            Taken::when_new(seeding.action, action, |action| seeding.action = action)
        }
        TorrentChange::LimitMatch(limits) => {
            let mode = Leaf::Set(match limits {
                LimitMatch::Any => SeedingGoalMode::Any,
                LimitMatch::All => SeedingGoalMode::All,
            });
            Taken::when_new(seeding.mode, mode, |mode| seeding.mode = mode)
        }
        TorrentChange::TempPath(folder) => {
            let kept = saved
                .incomplete_dir
                .as_deref()
                .is_some_and(|saved| saved != Path::new(folder.here()));
            let refusal = folder
                .state
                .refusal()
                .or(kept.then_some(ImportRefusalCode::FolderAlreadySet));
            match refusal {
                Some(code) => Taken::Refused(folder.into_here(), code),
                None => Taken::when_new(
                    saved.incomplete_dir.clone(),
                    Some(PathBuf::from(folder.here())),
                    |_| torrent.incomplete_dir = MaybeUndefined::Value(folder.into_here()),
                ),
            }
        }
        TorrentChange::MaxConnections(limit) => {
            Taken::when_new(saved.connections_limit, limit, |limit| {
                torrent.connections_limit = session_limit(limit);
            })
        }
        TorrentChange::MaxUploads(limit) => {
            Taken::when_new(saved.unchoke_slots_limit, limit, |limit| {
                torrent.unchoke_slots_limit = session_limit(limit);
            })
        }
        TorrentChange::Dht(on) => Taken::when_new(saved.dht, on, |on| torrent.dht = Some(on)),
        TorrentChange::Pex(on) => Taken::when_new(saved.pex, on, |on| torrent.pex = Some(on)),
        TorrentChange::Lsd(on) => Taken::when_new(saved.lsd, on, |on| torrent.lsd = Some(on)),
        TorrentChange::Encryption(mode) => {
            let mode = match mode {
                EncryptionMode::Allowed => TorrentEncryption::Allowed,
                EncryptionMode::Required => TorrentEncryption::Require,
                EncryptionMode::Disabled => TorrentEncryption::Disabled,
            };
            Taken::when_new(saved.encryption, mode, |mode| {
                torrent.encryption = Some(mode.into());
            })
        }
    }
}

// Null is no limit.
fn session_limit(limit: TorrentLimit) -> MaybeUndefined<std::num::NonZeroU32> {
    limit
        .count()
        .map_or(MaybeUndefined::Null, MaybeUndefined::Value)
}

fn goal<T>(limit: Limit<T>) -> Leaf<T> {
    match limit {
        Limit::Unlimited => Leaf::Off,
        Limit::At(value) => Leaf::Set(value),
    }
}

fn seeding_input(policy: SeedingPolicy) -> SeedingPolicyInput {
    SeedingPolicyInput {
        ratio_goal: Some(leaf_input(policy.ratio_goal)),
        seed_time_goal_minutes: Some(leaf_input(policy.seed_time_goal_minutes)),
        inactive_goal_minutes: Some(leaf_input(policy.inactive_goal_minutes)),
        mode: Some(leaf_input(policy.mode)),
        action: Some(leaf_input(policy.action)),
        seed_time_counting: Some(leaf_input(policy.seed_time_counting)),
    }
}

fn leaf_input<T, U: graphql_turbo::InputType + From<T>>(leaf: Leaf<T>) -> LeafInput<U> {
    let (state, value) = match leaf {
        Leaf::Inherit => (LeafStateGql::Inherit, None),
        Leaf::Off => (LeafStateGql::Off, None),
        Leaf::Set(value) => (LeafStateGql::Set, Some(value.into())),
    };
    LeafInput { state, value }
}
