// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::path::PathBuf;
use weaver_server_core::settings::SettingsArchivePasswordsQueries;
use weaver_server_core::settings::SettingsSchedulesQueries;
use weaver_server_core::settings::persistence::SettingsPersistenceQueries;
use weaver_server_core::settings::repository::SettingsRepositoryQueries;
use weaver_server_core::settings::service::{
    SETTINGS_MUTATION_GUARD, SettingsEdit, SettingsServiceQueries,
};

use graphql_turbo::{Context, MaybeUndefined, Object, Result};

use crate::settings::types::GeneralSettings;
use weaver_server_api_core::auth::{AdminGuard, graphql_error, invalid_input};
use weaver_server_api_core::observability::{
    persist_then_update_config, spawn_blocking_db, spawn_blocking_with, state_error,
    watch_folder_error,
};
use weaver_server_api_core::refusal_code::RefusalCode;
use weaver_server_api_types::settings::types::{
    DuplicatePolicySettingsInput, GeneralSettingsInput, WatchFolderScanReport,
    WatchFolderSettingsInput,
};
use weaver_server_core::posting::PostingRefusalCode;
use weaver_server_core::settings::SharedConfig;
use weaver_server_core::settings::folders::{take_folder_here, take_job_folder};
use weaver_server_core::settings::repository::TrackerRuleRefusal;
use weaver_server_core::settings::tracker_file;
use weaver_server_core::watch_folder::{WatchFolderConfig, WatchFolderMode, WatchFolderService};
use weaver_server_core::{Database, SchedulerHandle};
use weaver_server_disk::store::Location;

// The refusal of another torrent listen port while the environment pins it.
pub(crate) const TORRENT_PORT_PINNED: &str = "WEAVER_TORRENT_PORT is set in this deployment's \
     environment and pins the torrent listen port; change it there instead";

// Refuse a schedule rule this machine could never apply, judged against the
// live probe as the hardware-profile choice is.
async fn validate_schedule_input(
    ctx: &Context<'_>,
    input: &weaver_server_api_types::settings::types::ScheduleInput,
) -> Result<()> {
    let system = ctx.data::<weaver_server_api_core::context::SystemRuntimeContext>()?;
    let probe = system
        .profile
        .read()
        .map_err(|_| graphql_error(RefusalCode::Internal, "system profile unavailable"))?
        .clone();
    input
        .validate(&probe)
        .map_err(|refused| invalid_input(refused.to_string()))?;
    Ok(())
}

async fn schedule_response(
    _ctx: &Context<'_>,
    entries: Vec<weaver_server_core::bandwidth::ScheduleEntry>,
) -> Result<Vec<weaver_server_api_types::settings::types::Schedule>> {
    Ok(entries.into_iter().map(Into::into).collect())
}

// Adds the schedules `new` gives for the saved ones and puts them in force:
// the one way they are added. Gives every schedule saved then.
pub(crate) async fn add_schedules(
    ctx: &Context<'_>,
    new: impl FnOnce(
        &[weaver_server_core::bandwidth::ScheduleEntry],
    ) -> Vec<weaver_server_core::bandwidth::ScheduleEntry>,
) -> Result<Vec<weaver_server_core::bandwidth::ScheduleEntry>> {
    let db = ctx.data::<Database>()?.clone();
    let schedules_state = ctx
        .data::<weaver_server_core::bandwidth::schedule::SharedSchedules>()?
        .clone();
    let mut schedules_guard = schedules_state.write().await;
    let mut entries = spawn_blocking_with(
        {
            let db = db.clone();
            move || db.list_schedules()
        },
        state_error,
    )
    .await?;
    let added = new(&entries);
    if added.is_empty() {
        return Ok(entries);
    }
    entries.extend(added);
    let entries = spawn_blocking_with(
        move || {
            db.save_schedules(&entries)?;
            db.list_schedules()
        },
        state_error,
    )
    .await?;
    *schedules_guard = entries.clone();
    Ok(entries)
}

// Saves what `input` gives of the general settings and puts it in force: the
// one way they are saved. `_held` is the settings mutation lock, which the
// caller holds from reading what it changes.
pub(crate) async fn save_general_settings(
    ctx: &Context<'_>,
    _held: &tokio::sync::MutexGuard<'_, ()>,
    input: GeneralSettingsInput,
) -> Result<GeneralSettings> {
    let config = ctx.data::<SharedConfig>()?;
    let handle = ctx.data::<SchedulerHandle>()?;
    let db = ctx.data::<Database>()?;
    let normalized_intermediate_dir = normalize_settings_path_update(&input.intermediate_dir);
    let normalized_complete_dir = normalize_settings_path_update(&input.complete_dir);
    check_job_folders(
        config,
        &normalized_intermediate_dir,
        &normalized_complete_dir,
    )
    .await?;
    let cleanup_after_extract = input.cleanup_after_extract;
    let delete_failed_job_files = input.delete_failed_job_files;
    let history_retention_days = input
        .history_retention_days
        .map(|days| {
            u32::try_from(days)
                .ok()
                .filter(|days| *days <= weaver_server_core::settings::MAX_HISTORY_RETENTION_DAYS)
                .ok_or_else(|| {
                    weaver_server_api_core::auth::graphql_error(
                        RefusalCode::InvalidInput,
                        format!(
                            "historyRetentionDays must be between 0 and {}",
                            weaver_server_core::settings::MAX_HISTORY_RETENTION_DAYS
                        ),
                    )
                })
        })
        .transpose()?;
    let max_retries = input.max_retries;
    let propagation_delay_secs = input.propagation_delay_secs;
    let max_concurrent_nzbs = input
        .max_concurrent_nzbs
        .and_then(std::num::NonZeroU32::new);
    let enable_srrdb_lookup = input.enable_srrdb_lookup;
    let duplicate_policy_update = input.duplicate_policy.clone();
    let watch_folder_update = input
        .watch_folder
        .clone()
        .map(normalize_watch_folder_update)
        .transpose()?;
    if let Some(ref watch) = watch_folder_update {
        let mut candidate = {
            let cfg = config.read().await;
            cfg.watch_folder.clone()
        };
        if let MaybeUndefined::Value(path) = &watch.path {
            take_folder_here(path, candidate.path.as_deref())
                .map_err(|refused| invalid_input(refused.to_string()))?;
        }
        apply_watch_folder_update(&mut candidate, watch);
        candidate
            .validate()
            .map_err(|fault| invalid_input(fault.to_string()))?;
    }
    let seeding_update = match input.seeding {
        MaybeUndefined::Undefined => None,
        MaybeUndefined::Null => Some(None),
        // At the global level nothing is inherited.
        MaybeUndefined::Value(policy) => Some(Some(policy.into_policy()?.at_global())),
    };
    let upload_cap_update = match input.upload_cap {
        MaybeUndefined::Undefined => None,
        MaybeUndefined::Null => Some(None),
        MaybeUndefined::Value(cap) => Some(Some(cap)),
    };
    // Turning torrents off, or choosing again how a wind-down ends: how
    // the torrents still running end, `None` for at once.
    let mut wind_down = None;
    let search_update = input
        .torrent
        .as_ref()
        .is_some_and(|torrent| torrent.cross_seed_search.is_some());
    let cross_seeding_switch = input
        .torrent
        .as_ref()
        .and_then(|torrent| torrent.cross_seed_enabled);
    let torrent_update = match &input.torrent {
        Some(update) => {
            // Torrents this run of the server does not have cannot be
            // turned on; the rest of their settings still save.
            if update.enabled == Some(true) {
                ctx.data::<weaver_server_core::torrents::TorrentAvailability>()?
                    .may_turn_on()
                    .map_err(|refusal| {
                        weaver_server_api_core::auth::graphql_error(
                            RefusalCode::TorrentsUnavailable,
                            refusal.to_string(),
                        )
                    })?;
            }
            let mut torrent = config.read().await.torrent.clone();
            // A pinned port is refused rather than saved and ignored; the
            // port it already is saves as an unchanged one.
            if torrent.base_port_pinned
                && update
                    .base_port
                    .is_some_and(|port| port != torrent.base_port)
            {
                return Err(graphql_error(RefusalCode::EnvPinned, TORRENT_PORT_PINNED));
            }
            if update.enabled == Some(false) && (torrent.enabled || update.when_disabled.is_some())
            {
                wind_down = Some(update.when_disabled.unwrap_or_default().wind_down());
            }
            for (dir, saved) in [
                (&update.session_dir, &torrent.session_dir),
                (&update.incomplete_dir, &torrent.incomplete_dir),
            ] {
                if let MaybeUndefined::Value(dir) = dir {
                    let saved = saved.as_deref().and_then(std::path::Path::to_str);
                    take_folder_here(dir.trim(), saved)
                        .map_err(|refused| invalid_input(refused.to_string()))?;
                }
            }
            let saved = torrent.blocklist.clone();
            // Before the rest of the update, which goes by it: what it is run
            // with is known, and what was stored of it is back.
            if let Some(enabled) = cross_seeding_switch {
                let db = db.clone();
                torrent = spawn_blocking_with(
                    move || db.switch_cross_seeding(torrent, enabled),
                    state_error,
                )
                .await?;
            }
            update.apply(&mut torrent);
            if let MaybeUndefined::Value(asked) = &update.blocklist {
                torrent.blocklist = Some(
                    weaver_server_api_core::secret_text::stored_blocklist(
                        ctx,
                        saved.as_deref(),
                        asked,
                    )
                    .await?,
                );
            }
            let torrent = torrent
                .checked()
                .map_err(|faults| torrent_refused(&faults))?;
            Some(torrent)
        }
        None => None,
    };
    // Posting turned on or off; a value it already has is no change.
    let posting_update = match input.posting.and_then(|posting| posting.enabled) {
        // A server without uploads cannot turn posting on, and nothing of
        // the request is saved.
        Some(true)
            if ctx
                .data_opt::<weaver_server_core::posting::UploadActivity>()
                .is_some_and(|uploads| !uploads.available()) =>
        {
            return Err(graphql_error(
                RefusalCode::Posting(PostingRefusalCode::UploadsUnavailable),
                "this server has no uploads",
            ));
        }
        Some(enabled) if enabled != config.read().await.posting.enabled => Some(enabled),
        _ => None,
    };
    let should_reconcile_watch_folder = watch_folder_update.is_some();
    let should_update_paths =
        !normalized_intermediate_dir.is_undefined() || !normalized_complete_dir.is_undefined();

    let settings_persist = {
        let normalized_intermediate_dir = normalized_intermediate_dir.clone();
        let normalized_complete_dir = normalized_complete_dir.clone();
        let watch_folder_update = watch_folder_update.clone();
        let duplicate_policy_update = duplicate_policy_update.clone();
        let torrent_update = torrent_update.clone();
        let db = db.clone();
        async move {
            spawn_blocking_db(
                "settings.mutation.update_settings.persist",
                move || -> std::result::Result<(), weaver_server_core::StateError> {
                    let mut edit = SettingsEdit::default();
                    match &normalized_intermediate_dir {
                        MaybeUndefined::Undefined => {}
                        MaybeUndefined::Null => edit.remove("intermediate_dir"),
                        MaybeUndefined::Value(v) => edit.set("intermediate_dir", v),
                    }
                    match &normalized_complete_dir {
                        MaybeUndefined::Undefined => {}
                        MaybeUndefined::Null => edit.remove("complete_dir"),
                        MaybeUndefined::Value(v) => edit.set("complete_dir", v),
                    }
                    if let Some(v) = cleanup_after_extract {
                        edit.set("cleanup_after_extract", v);
                    }
                    if let Some(v) = max_retries {
                        edit.set("retry.max_retries", v);
                    }
                    if let Some(ref watch) = watch_folder_update {
                        if let Some(mode) = watch.mode {
                            edit.set("watch_folder.mode", mode.as_str());
                        }
                        match &watch.path {
                            MaybeUndefined::Undefined => {}
                            MaybeUndefined::Null => edit.remove("watch_folder.path"),
                            MaybeUndefined::Value(path) => edit.set("watch_folder.path", path),
                        }
                        if let Some(value) = watch.poll_interval_secs {
                            edit.set("watch_folder.poll_interval_secs", value);
                        }
                        if let Some(value) = watch.stability_secs {
                            edit.set("watch_folder.stability_secs", value);
                        }
                        if let Some(value) = watch.category_from_subfolders {
                            edit.set("watch_folder.category_from_subfolders", value);
                        }
                        if let Some(value) = watch.scanning_paused {
                            edit.set("watch_folder.scanning_paused", value);
                        }
                    }
                    if let Some(ref duplicate_policy) = duplicate_policy_update {
                        if let Some(value) = duplicate_policy.strict_active_or_success {
                            edit.set(
                                "duplicate_policy.strict_active_or_success",
                                weaver_server_core::jobs::DuplicateAction::from(value).as_str(),
                            );
                        }
                        if let Some(value) = duplicate_policy.strict_failed_or_cancelled {
                            edit.set(
                                "duplicate_policy.strict_failed_or_cancelled",
                                weaver_server_core::jobs::DuplicateAction::from(value).as_str(),
                            );
                        }
                        if let Some(value) = duplicate_policy.article_layout_active_or_success {
                            edit.set(
                                "duplicate_policy.article_layout_active_or_success",
                                weaver_server_core::jobs::DuplicateAction::from(value).as_str(),
                            );
                        }
                        if let Some(value) = duplicate_policy.article_layout_failed_or_cancelled {
                            edit.set(
                                "duplicate_policy.article_layout_failed_or_cancelled",
                                weaver_server_core::jobs::DuplicateAction::from(value).as_str(),
                            );
                        }
                        if let Some(value) = duplicate_policy.article_set {
                            edit.set(
                                "duplicate_policy.article_set",
                                weaver_server_core::jobs::DuplicateAction::from(value).as_str(),
                            );
                        }
                        if let Some(value) = duplicate_policy.normalized_name {
                            edit.set(
                                "duplicate_policy.normalized_name",
                                weaver_server_core::jobs::DuplicateAction::from(value).as_str(),
                            );
                        }
                    }
                    if let Some(limit) = max_concurrent_nzbs {
                        edit.set("max_concurrent_nzbs", limit);
                    }
                    if let Some(seconds) = propagation_delay_secs {
                        edit.set("propagation_delay_secs", seconds);
                    }
                    if let Some(enabled) = enable_srrdb_lookup {
                        edit.set("delivery_naming.enable_srrdb_lookup", enabled);
                    }
                    if let Some(policy) = seeding_update {
                        edit.seeding(policy.as_ref());
                    }
                    if let Some(cap) = upload_cap_update {
                        edit.upload_cap(cap);
                    }
                    if let Some(ref torrent) = torrent_update {
                        edit.torrent(torrent);
                    }
                    if let Some(delete) = delete_failed_job_files {
                        edit.set("delete_failed_job_files", delete);
                    }
                    if let Some(days) = history_retention_days {
                        edit.set("history_retention_days", days);
                    }
                    if let Some(enabled) = posting_update {
                        edit.posting(enabled);
                    }
                    edit.commit(&db)
                },
            )
            .await
        }
    };

    // How the torrents still running end is taken before the settings
    // that turn torrents off are saved: any caller that hands the saved
    // settings to the torrents before this mutation does finds it.
    let torrents = ctx.data_opt::<weaver_server_core::torrents::service::TorrentService>();
    let wind_down_was = match (wind_down, torrents) {
        (Some(wind_down), Some(torrents)) => Some(torrents.wind_down_when_off(wind_down).await),
        _ => None,
    };
    let saved = persist_then_update_config(
        config,
        "settings.mutation.update_settings.apply",
        settings_persist,
        move |cfg| {
            match &normalized_intermediate_dir {
                MaybeUndefined::Undefined => {}
                MaybeUndefined::Null => cfg.intermediate_dir = None,
                MaybeUndefined::Value(intermediate_dir) => {
                    cfg.intermediate_dir = Some(intermediate_dir.clone());
                }
            }
            match &normalized_complete_dir {
                MaybeUndefined::Undefined => {}
                MaybeUndefined::Null => cfg.complete_dir = None,
                MaybeUndefined::Value(complete_dir) => {
                    cfg.complete_dir = Some(complete_dir.clone());
                }
            }
            if let Some(cleanup) = cleanup_after_extract {
                cfg.cleanup_after_extract = Some(cleanup);
            }
            if let Some(delete) = delete_failed_job_files {
                cfg.delete_failed_job_files = Some(delete);
            }
            if let Some(days) = history_retention_days {
                cfg.history_retention_days = Some(days);
            }
            if let Some(limit) = max_concurrent_nzbs {
                cfg.max_concurrent_nzbs = Some(limit);
            }
            if let Some(seconds) = propagation_delay_secs {
                cfg.propagation_delay_secs = Some(seconds);
            }
            if let Some(retries) = max_retries {
                let retry = cfg
                    .retry
                    .get_or_insert(weaver_server_core::settings::RetryOverrides {
                        max_retries: None,
                        base_delay_secs: None,
                        multiplier: None,
                    });
                retry.max_retries = Some(retries);
            }
            if let Some(enabled) = enable_srrdb_lookup {
                cfg.delivery_naming
                    .get_or_insert_with(Default::default)
                    .enable_srrdb_lookup = Some(enabled);
            }
            if let Some(ref watch) = watch_folder_update {
                apply_watch_folder_update(&mut cfg.watch_folder, watch);
            }
            if let Some(ref duplicate_policy) = duplicate_policy_update {
                apply_duplicate_policy_update(&mut cfg.duplicate_policy, duplicate_policy);
            }
            if let Some(policy) = seeding_update {
                cfg.seeding = policy;
            }
            if let Some(cap) = upload_cap_update {
                cfg.upload_cap = cap;
            }
            // The WebRTC setting, when this save changes it.
            let webrtc_changed = torrent_update
                .as_ref()
                .filter(|torrent| torrent.webrtc != cfg.torrent.webrtc)
                .map(|torrent| torrent.webrtc);
            if let Some(ref torrent) = torrent_update {
                cfg.torrent = torrent.clone();
            }
            if let Some(enabled) = posting_update {
                cfg.posting.enabled = enabled;
            }

            let runtime_paths = should_update_paths.then(|| {
                (
                    PathBuf::from(&cfg.data_dir),
                    Location::from_text(&cfg.intermediate_dir()),
                    Location::from_text(&cfg.complete_dir()),
                )
            });
            let settings = GeneralSettings::from(&*cfg);
            (settings, runtime_paths, webrtc_changed)
        },
    )
    .await;
    let (settings, runtime_paths, webrtc_changed) = match saved {
        Ok(saved) => saved,
        Err(error) => {
            if let (Some(was), Some(torrents)) = (wind_down_was, torrents) {
                torrents.keep_wind_down_after_failed_save(was).await;
            }
            return Err(error);
        }
    };

    // A step that fails before posting is switched on leaves it as never
    // switched on: saved off again, with nothing of it built yet.
    let applied: Result<()> = async {
        if let Some(seconds) = propagation_delay_secs {
            handle
                .set_propagation_delay(seconds)
                .await
                .map_err(weaver_server_api_core::observability::scheduler_error)?;
        }
        if let Some(limit) = max_concurrent_nzbs {
            handle
                .set_max_concurrent_nzbs(limit)
                .await
                .map_err(weaver_server_api_core::observability::scheduler_error)?;
        }
        // The pipeline re-applies the tuning on its own turn, so WebRTC's
        // memory is counted only while the setting is on.
        if let Some(webrtc) = webrtc_changed {
            handle.set_webrtc(webrtc);
        }

        // Apply directory changes immediately so new jobs use them without restart.
        if let Some((data_dir, intermediate_dir, complete_dir)) = runtime_paths {
            let _ = handle
                .update_runtime_paths(data_dir, intermediate_dir, complete_dir)
                .await;
        }
        if should_reconcile_watch_folder {
            let watch_folder = ctx.data::<WatchFolderService>()?;
            watch_folder
                .reconcile_from_config()
                .await
                .map_err(watch_folder_error)?;
        }
        weaver_server_api_shared::torrents::reconcile(ctx).await?;
        if cross_seeding_switch.is_some() {
            ctx.data::<weaver_server_core::rss::RssService>()?
                .cross_seeding_changed();
        } else if search_update {
            ctx.data::<weaver_server_core::rss::RssService>()?
                .search_changed();
        }
        Ok(())
    }
    .await;
    if let Err(error) = applied {
        if posting_update == Some(true)
            && let Err(undo) = switch_posting_back_off(config, db).await
        {
            tracing::warn!(error = %undo.message, "posting could not be saved off after the settings save failed");
        }
        return Err(error);
    }
    if let Some(enabled) = posting_update {
        let posting = ctx.data_opt::<weaver_server_core::posting::PostingService>();
        apply_posting_switch(config, db, handle, posting, enabled).await?;
    }

    Ok(settings)
}

#[derive(Default)]
pub struct SettingsMutation;

#[Object]
impl SettingsMutation {
    #[graphql(guard = "AdminGuard")]
    async fn update_web_appearance(
        &self,
        ctx: &Context<'_>,
        input: crate::settings::appearance::WebAppearanceInput,
    ) -> Result<crate::settings::appearance::WebAppearance> {
        let store = ctx
            .data::<crate::settings::appearance::AppearanceStore>()?
            .clone();
        let db = ctx.data::<Database>()?.clone();
        spawn_blocking_db("settings.mutation.update_web_appearance", move || {
            store.save(&db, input)
        })
        .await
    }

    /// Keeps a confirmation from being shown again, and answers every id
    /// kept. An id is 1 to 64 characters of `a-z`, `0-9`, `.` and `-`
    /// (`CONFIRMATION_ID_INVALID`); at most 64 are kept
    /// (`CONFIRMATIONS_FULL`). An id already kept is answered as it is.
    #[graphql(guard = "AdminGuard")]
    async fn dismiss_confirmation(&self, ctx: &Context<'_>, id: String) -> Result<Vec<String>> {
        let store = ctx
            .data::<crate::settings::confirmations::DismissedConfirmations>()?
            .clone();
        let db = ctx.data::<Database>()?.clone();
        spawn_blocking_db("settings.mutation.dismiss_confirmation", move || {
            store.dismiss(&db, id)
        })
        .await
    }

    #[graphql(guard = "AdminGuard")]
    async fn update_archive_password_settings(
        &self,
        ctx: &Context<'_>,
        passwords: Option<Vec<String>>,
        password_file: MaybeUndefined<String>,
    ) -> Result<weaver_server_api_types::settings::types::ArchivePasswordSettings> {
        let db = ctx.data::<Database>()?.clone();
        let password_file = match password_file {
            MaybeUndefined::Undefined => None,
            MaybeUndefined::Null => Some(None),
            MaybeUndefined::Value(file) => Some(Some(file)),
        };
        let (has_passwords, password_file) = spawn_blocking_with(
            move || {
                db.save_archive_password_settings(passwords, password_file)?;
                db.archive_password_settings()
            },
            state_error,
        )
        .await?;
        Ok(
            weaver_server_api_types::settings::types::ArchivePasswordSettings {
                has_passwords,
                password_file,
            },
        )
    }

    /// Choose how hard Weaver leans on this machine.
    ///
    /// A profile the machine cannot honour is refused by name rather than
    /// quietly downgraded, so an operator who asked for more is told what the
    /// hardware is short of.
    #[graphql(guard = "AdminGuard")]
    async fn set_hardware_profile(
        &self,
        ctx: &Context<'_>,
        profile: weaver_server_api_types::settings::types::HardwareProfileGql,
    ) -> Result<weaver_server_api_types::settings::types::HardwareProfileSettings> {
        use weaver_server_core::runtime::HardwareProfile;
        use weaver_server_core::settings::HARDWARE_PROFILE_SETTING;

        let config = ctx.data::<SharedConfig>()?;
        let db = ctx.data::<Database>()?;
        let handle = ctx.data::<SchedulerHandle>()?;
        let system = ctx.data::<weaver_server_api_core::context::SystemRuntimeContext>()?;
        let _mutation_guard = SETTINGS_MUTATION_GUARD.lock().await;

        let detected = system
            .profile
            .read()
            .map_err(|_| graphql_error(RefusalCode::Internal, "system profile unavailable"))?
            .clone();
        let chosen: HardwareProfile = profile.into();
        if let Some(requirement) = chosen.unmet_requirement(&detected) {
            return Err(invalid_input(requirement.to_string()));
        }

        let persist = {
            let db = db.clone();
            let stored = chosen.as_str();
            async move {
                spawn_blocking_db(
                    "settings.mutation.set_hardware_profile.persist",
                    move || -> std::result::Result<(), weaver_server_core::StateError> {
                        db.set_setting(HARDWARE_PROFILE_SETTING, stored)
                    },
                )
                .await
            }
        };
        persist_then_update_config(
            config,
            "settings.mutation.set_hardware_profile",
            persist,
            |cfg| {
                cfg.hardware_profile = Some(chosen);
            },
        )
        .await?;

        // Every limit the profile decides, thread pools included, applies to
        // the next download, decode and extraction that starts; work already
        // running finishes under the limits it started with. A schedule rule
        // with a profile in force keeps it until the schedule lets go.
        handle
            .set_hardware_profile(chosen)
            .await
            .map_err(weaver_server_api_core::observability::scheduler_error)?;

        Ok(
            weaver_server_api_types::settings::types::HardwareProfileSettings::resolve(
                Some(chosen),
                &detected,
                handle,
                crate::settings::query::HardwareProfileField::Options.asked(&ctx.look_ahead()),
            ),
        )
    }

    /// Update general settings.
    #[graphql(guard = "AdminGuard")]
    async fn update_settings(
        &self,
        ctx: &Context<'_>,
        input: GeneralSettingsInput,
    ) -> Result<GeneralSettings> {
        let held = SETTINGS_MUTATION_GUARD.lock().await;
        save_general_settings(ctx, &held, input).await
    }

    /// Hold first-run setup open until the wizard finishes it.
    #[graphql(guard = "AdminGuard")]
    async fn begin_first_run_setup(
        &self,
        ctx: &Context<'_>,
    ) -> Result<crate::settings::first_run::FirstRunSetup> {
        let db = ctx.data::<Database>()?;
        let config = ctx.data::<SharedConfig>()?;
        crate::settings::first_run::begin(db, config).await
    }

    /// End first-run setup, finished or skipped, so it never shows again.
    #[graphql(guard = "AdminGuard")]
    async fn finish_first_run_setup(
        &self,
        ctx: &Context<'_>,
    ) -> Result<crate::settings::first_run::FirstRunSetup> {
        let db = ctx.data::<Database>()?;
        crate::settings::first_run::finish(db).await
    }

    /// Record that the access-model notice was read, so it never shows again.
    #[graphql(guard = "AdminGuard")]
    async fn dismiss_security_upgrade_notice(
        &self,
        ctx: &Context<'_>,
    ) -> Result<crate::settings::security_upgrade_notice::SecurityUpgradeNotice> {
        let db = ctx.data::<Database>()?;
        let auth_cache = ctx.data::<weaver_server_core::auth::LoginAuthCache>()?;
        crate::settings::security_upgrade_notice::dismiss(db, auth_cache).await
    }

    #[graphql(guard = "AdminGuard")]
    async fn scan_watch_folder(&self, ctx: &Context<'_>) -> Result<WatchFolderScanReport> {
        let watch_folder = ctx.data::<WatchFolderService>()?;
        let report = watch_folder.scan_now().await.map_err(watch_folder_error)?;
        Ok(report.into())
    }

    #[graphql(guard = "AdminGuard")]
    async fn create_schedule(
        &self,
        ctx: &Context<'_>,
        input: weaver_server_api_types::settings::types::ScheduleInput,
    ) -> Result<Vec<weaver_server_api_types::settings::types::Schedule>> {
        validate_schedule_input(ctx, &input).await?;
        let entry = input
            .into_entry()
            .map_err(|refused| invalid_input(refused.to_string()))?;
        let entries = add_schedules(ctx, |_| vec![entry]).await?;
        schedule_response(ctx, entries).await
    }
    #[graphql(guard = "AdminGuard")]
    async fn update_schedule(
        &self,
        ctx: &Context<'_>,
        id: String,
        input: weaver_server_api_types::settings::types::ScheduleInput,
    ) -> Result<Vec<weaver_server_api_types::settings::types::Schedule>> {
        let db = ctx.data::<Database>()?.clone();
        let schedules_state = ctx
            .data::<weaver_server_core::bandwidth::schedule::SharedSchedules>()?
            .clone();
        validate_schedule_input(ctx, &input).await?;
        let mut schedules_guard = schedules_state.write().await;
        let mut entries = spawn_blocking_with(
            {
                let db = db.clone();
                move || db.list_schedules()
            },
            state_error,
        )
        .await?;
        if let Some(existing) = entries.iter_mut().find(|e| e.id == id) {
            let mut updated = input
                .into_entry()
                .map_err(|refused| invalid_input(refused.to_string()))?;
            updated.id = existing.id.clone();
            *existing = updated;
        }
        let entries_for_save = entries.clone();
        let entries = spawn_blocking_with(
            move || {
                db.save_schedules(&entries_for_save)?;
                db.list_schedules()
            },
            state_error,
        )
        .await?;
        *schedules_guard = entries.clone();
        drop(schedules_guard);
        schedule_response(ctx, entries).await
    }
    #[graphql(guard = "AdminGuard")]
    async fn delete_schedule(
        &self,
        ctx: &Context<'_>,
        id: String,
    ) -> Result<Vec<weaver_server_api_types::settings::types::Schedule>> {
        let db = ctx.data::<Database>()?.clone();
        let schedules_state = ctx
            .data::<weaver_server_core::bandwidth::schedule::SharedSchedules>()?
            .clone();
        let mut schedules_guard = schedules_state.write().await;
        let mut entries = spawn_blocking_with(
            {
                let db = db.clone();
                move || db.list_schedules()
            },
            state_error,
        )
        .await?;
        entries.retain(|e| e.id != id);
        let entries_for_save = entries.clone();
        let entries = spawn_blocking_with(
            move || {
                db.save_schedules(&entries_for_save)?;
                db.list_schedules()
            },
            state_error,
        )
        .await?;
        *schedules_guard = entries.clone();
        drop(schedules_guard);
        schedule_response(ctx, entries).await
    }
    #[graphql(guard = "AdminGuard")]
    async fn toggle_schedule(
        &self,
        ctx: &Context<'_>,
        id: String,
        enabled: bool,
    ) -> Result<Vec<weaver_server_api_types::settings::types::Schedule>> {
        let db = ctx.data::<Database>()?.clone();
        let schedules_state = ctx
            .data::<weaver_server_core::bandwidth::schedule::SharedSchedules>()?
            .clone();
        let mut schedules_guard = schedules_state.write().await;
        let mut entries = spawn_blocking_with(
            {
                let db = db.clone();
                move || db.list_schedules()
            },
            state_error,
        )
        .await?;
        if let Some(existing) = entries.iter_mut().find(|e| e.id == id) {
            existing.enabled = enabled;
        }
        let entries_for_save = entries.clone();
        let entries = spawn_blocking_with(
            move || {
                db.save_schedules(&entries_for_save)?;
                db.list_schedules()
            },
            state_error,
        )
        .await?;
        *schedules_guard = entries.clone();
        drop(schedules_guard);
        schedule_response(ctx, entries).await
    }

    /// Add a tracker rule, or replace the one `id` names. Every torrent's
    /// trackers are matched against the rules again.
    #[graphql(guard = "AdminGuard")]
    async fn save_tracker_rule(
        &self,
        ctx: &Context<'_>,
        id: Option<u32>,
        input: weaver_server_api_types::settings::types::TrackerRuleInput,
    ) -> Result<Vec<weaver_server_api_types::settings::types::TrackerRule>> {
        // An input naming no certificate keeps the rule's.
        let keeps_ssl = input.ssl.is_undefined();
        // Archive passwords come only from a tracker file; the editor may
        // clear them, never set them.
        let keeps_passwords = !input.clear_archive_passwords;
        let rule = input.into_rule(id.unwrap_or(0))?;
        let db = ctx.data::<Database>()?.clone();
        let _guard = SETTINGS_MUTATION_GUARD.lock().await;
        // The rule's transports, resolved over the global ones, leave one
        // on; its preferences are kept as set.
        let global = ctx.data::<SharedConfig>()?.read().await.torrent.transports;
        rule.transports
            .checked(global)
            .map_err(|fault| invalid_input(fault.to_string()))?;
        let (routed, rules) = spawn_blocking_with(
            move || {
                let routed = previous_routes(&db)?;
                let now = chrono::Utc::now().timestamp_millis();
                let rules = db.save_tracker_rule(id, rule, keeps_ssl, keeps_passwords, now)?;
                Ok::<_, weaver_server_core::StateError>(rules.map(|rules| (routed, rules)))
            },
            state_error,
        )
        .await?
        .map_err(tracker_rule_refusal)?;
        tracker_rules_saved(ctx, &routed, rules).await
    }

    /// Delete a tracker rule. The torrents it matched follow the rule their
    /// trackers match next, or none.
    #[graphql(guard = "AdminGuard")]
    async fn delete_tracker_rule(
        &self,
        ctx: &Context<'_>,
        id: u32,
    ) -> Result<Vec<weaver_server_api_types::settings::types::TrackerRule>> {
        let db = ctx.data::<Database>()?.clone();
        let _guard = SETTINGS_MUTATION_GUARD.lock().await;
        let (routed, rules) = spawn_blocking_with(
            move || {
                let routed = previous_routes(&db)?;
                db.delete_tracker_rule(id)?;
                Ok::<_, weaver_server_core::StateError>((routed, db.list_tracker_rules()?))
            },
            state_error,
        )
        .await?;
        tracker_rules_saved(ctx, &routed, rules).await
    }

    /// What importing a tracker file, base64, would do. Nothing is kept.
    #[graphql(guard = "AdminGuard")]
    async fn preview_tracker_file(
        &self,
        ctx: &Context<'_>,
        file: String,
        password: Option<String>,
    ) -> Result<weaver_server_api_types::settings::types::TrackerFilePreview> {
        let db = ctx.data::<Database>()?.clone();
        let bytes = decode_tracker_file(&file)?;
        let preview = spawn_blocking_with(
            move || {
                let read = tracker_file::read(&bytes, password.as_deref());
                let file = match read {
                    Ok(file) => file,
                    Err(refusal) => return Ok(Err(refusal)),
                };
                let rules = db.list_tracker_rules()?;
                let rule = match file.rule_in(&rules) {
                    Ok(rule) => rule,
                    Err(refusal) => return Ok(Err(refusal)),
                };
                let fingerprint = tracker_file::fingerprint(&bytes, rule);
                Ok::<_, weaver_server_core::StateError>(Ok(file.preview(rule, fingerprint)))
            },
            state_error,
        )
        .await?
        .map_err(|refusal| graphql_error(RefusalCode::Conflict, refusal.to_string()))?;
        Ok(preview.into())
    }

    /// Import a tracker file, base64, as its preview showed it, and return
    /// every rule. A file or rule changed since the preview is refused.
    #[graphql(guard = "AdminGuard")]
    async fn apply_tracker_file(
        &self,
        ctx: &Context<'_>,
        file: String,
        password: Option<String>,
        fingerprint: String,
    ) -> Result<Vec<weaver_server_api_types::settings::types::TrackerRule>> {
        let db = ctx.data::<Database>()?.clone();
        let bytes = decode_tracker_file(&file)?;
        let _guard = SETTINGS_MUTATION_GUARD.lock().await;
        let rules = spawn_blocking_with(
            move || {
                let file = match tracker_file::read(&bytes, password.as_deref()) {
                    Ok(file) => file,
                    Err(refusal) => return Ok(Err(ImportRefused::File(refusal))),
                };
                let mut rules = db.list_tracker_rules()?;
                let rule = match file.rule_in(&rules) {
                    Ok(rule) => rule,
                    Err(refusal) => return Ok(Err(ImportRefused::File(refusal))),
                };
                if tracker_file::fingerprint(&bytes, rule) != fingerprint {
                    return Ok(Err(ImportRefused::StalePreview));
                }
                let routed = routed_rules(&rules);
                let now = chrono::Utc::now().timestamp_millis();
                match db.apply_tracker_file_to_snapshot(&file, now, &mut rules) {
                    Err(weaver_server_core::StateError::Conflict(refusal)) => {
                        return Ok(Err(ImportRefused::NotApplied(refusal)));
                    }
                    applied => applied?,
                };
                Ok::<_, weaver_server_core::StateError>(Ok((routed, rules)))
            },
            state_error,
        )
        .await?
        .map_err(|refusal| graphql_error(RefusalCode::Conflict, refusal.to_string()))?;
        let (routed, rules) = rules;
        tracker_rules_saved(ctx, &routed, rules).await
    }

    /// Release a rule from the tracker file that filled it, keeping every
    /// value it holds, and return every rule.
    #[graphql(guard = "AdminGuard")]
    async fn unbind_tracker_rule(
        &self,
        ctx: &Context<'_>,
        id: u32,
    ) -> Result<Vec<weaver_server_api_types::settings::types::TrackerRule>> {
        let db = ctx.data::<Database>()?.clone();
        let _guard = SETTINGS_MUTATION_GUARD.lock().await;
        let (routed, rules) = spawn_blocking_with(
            move || {
                let routed = previous_routes(&db)?;
                let now = chrono::Utc::now().timestamp_millis();
                if !db.unbind_tracker_rule(id, now)? {
                    return Ok(Err(TrackerRuleRefusal::NotFound(id)));
                }
                Ok::<_, weaver_server_core::StateError>(Ok((routed, db.list_tracker_rules()?)))
            },
            state_error,
        )
        .await?
        .map_err(tracker_rule_refusal)?;
        tracker_rules_saved(ctx, &routed, rules).await
    }
}

// Why a tracker file was not imported.
#[derive(Debug, thiserror::Error)]
enum ImportRefused {
    // The file does not read, or fits no one rule.
    #[error("{0}")]
    File(tracker_file::TrackerFileFault),
    // The file or its rule changed since the preview.
    #[error("stale preview")]
    StalePreview,
    // The rules would not take it.
    #[error("{0}")]
    NotApplied(weaver_server_db::persistence::ConflictFault),
}

// A tracker rule not saved, worded as it stands: a locked field or a host
// another rule covers is a conflict, a name in use is taken, and an id of no
// rule is not found.
fn tracker_rule_refusal(refusal: TrackerRuleRefusal) -> graphql_turbo::Error {
    let code = match &refusal {
        TrackerRuleRefusal::Locked(_) | TrackerRuleRefusal::Covered { .. } => RefusalCode::Conflict,
        TrackerRuleRefusal::NameTaken(_) => RefusalCode::NameTaken,
        TrackerRuleRefusal::NotFound(_) => RefusalCode::NotFound,
    };
    graphql_error(code, refusal.to_string())
}

fn previous_routes(db: &Database) -> std::result::Result<Vec<u32>, weaver_server_core::StateError> {
    Ok(db
        .routed_tracker_rules()?
        .into_iter()
        .map(|(id, _)| id)
        .collect())
}

// The tracker rules that route their torrents themselves: each is a route
// consumer of its own (`torrent_route`), by id.
fn routed_rules(rules: &[weaver_server_core::settings::model::TrackerRule]) -> Vec<u32> {
    rules
        .iter()
        .filter(|rule| rule.torrent_route)
        .map(|rule| rule.id)
        .collect()
}

// After the tracker rules are saved: the routes reload only when the rules
// that route their torrents themselves changed (`routed`, read before the
// save), as no other rule field is read by the routes; then the torrents
// take the rules as saved, whether or not the routes reloaded.
async fn tracker_rules_saved(
    ctx: &Context<'_>,
    routed: &[u32],
    rules: Vec<weaver_server_core::settings::model::TrackerRule>,
) -> Result<Vec<weaver_server_api_types::settings::types::TrackerRule>> {
    let routes = if routed_rules(&rules) == routed {
        Ok(())
    } else {
        weaver_server_api_shared::routes::refresh(ctx).await
    };
    let (saved, response) = spawn_blocking_with(
        move || {
            let response = rules.iter().cloned().map(Into::into).collect();
            Ok((rules, response))
        },
        state_error,
    )
    .await?;
    if let Some(torrents) = ctx.data_opt::<weaver_server_core::torrents::service::TorrentService>()
    {
        torrents.apply_tracker_rules(saved).await;
    }
    routes.map(|_| response)
}

// What cannot be saved in this build, or while cross-seeding is off, is refused
// by its own code.
fn torrent_refused(
    faults: &[weaver_server_core::settings::faults::TorrentSettingsFault],
) -> graphql_turbo::Error {
    use weaver_server_core::settings::faults::TorrentSettingsFault;
    use weaver_server_core::settings::model::SearchingRefusal;
    let refused = faults.iter().find_map(|fault| match fault {
        TorrentSettingsFault::CrossSeeding(refused) => Some(SearchingRefusal::from(*refused)),
        TorrentSettingsFault::SearchSources(refused) => Some((*refused).into()),
        TorrentSettingsFault::TransportsOff
        | TorrentSettingsFault::StunServer
        | TorrentSettingsFault::SendBuffer
        | TorrentSettingsFault::BootstrapNode(_)
        | TorrentSettingsFault::IncompleteDir
        | TorrentSettingsFault::BannedEntry(_)
        | TorrentSettingsFault::PartialMissingPercent
        | TorrentSettingsFault::PartialMissingBytes => None,
    });
    match refused {
        Some(refused) => weaver_server_api_shared::torrents::not_on(refused),
        None => invalid_input(joined(faults)),
    }
}

// Every fault of the torrent settings, as one sentence.
fn joined(faults: &[weaver_server_core::settings::faults::TorrentSettingsFault]) -> String {
    faults
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join("; ")
}

// The bytes of an uploaded tracker file, refused past the largest a tracker
// file may be before any of it is decoded.
fn decode_tracker_file(file: &str) -> Result<Vec<u8>> {
    use base64::Engine as _;
    let limit = tracker_file::MAX_UPLOAD_BYTES;
    if file.len() > limit.div_ceil(3) * 4 {
        return Err(graphql_error(
            RefusalCode::UploadTooLarge,
            format!("The tracker file is larger than {} KiB.", limit / 1024),
        ));
    }
    base64::engine::general_purpose::STANDARD
        .decode(file.trim())
        .map_err(|_| invalid_input("The tracker file is not base64."))
}

// Posting turned on or off puts in force, or takes out, every server's
// posting route: the routes reload so the socket ledger charges posting
// routes only while posting is on, then a new pool generation builds or drops
// the post dialers, as a posting route's save does. The caller holds the
// settings mutation lock from reading the value it changes to here, so two
// saves of the switch never interleave.
async fn apply_posting_switch(
    config: &SharedConfig,
    db: &Database,
    handle: &SchedulerHandle,
    posting: Option<&weaver_server_core::posting::PostingService>,
    enabled: bool,
) -> Result<()> {
    switch_posting(
        &LivePostingSwitch {
            config,
            db,
            handle,
            posting,
        },
        enabled,
    )
    .await
}

// The steps of the posting switch once the setting is saved.
trait PostingSwitchSteps {
    // Tell the posting service on.
    async fn service_on(&self) -> Result<()>;
    // Tell the posting service off, and wait for its run under way to end.
    async fn service_off(&self) -> Result<()>;
    // Reload the routes and build a new pool generation for the setting as
    // it is in memory now.
    async fn rebuild(&self) -> Result<()>;
    // Save posting off again, in the database and in memory.
    async fn save_off(&self) -> Result<()>;
}

struct LivePostingSwitch<'a> {
    config: &'a SharedConfig,
    db: &'a Database,
    handle: &'a SchedulerHandle,
    posting: Option<&'a weaver_server_core::posting::PostingService>,
}

impl PostingSwitchSteps for LivePostingSwitch<'_> {
    async fn service_on(&self) -> Result<()> {
        if let Some(posting) = self.posting {
            posting
                .set_enabled(true)
                .await
                .map_err(|error| graphql_error(RefusalCode::Internal, error.to_string()))?;
        }
        Ok(())
    }

    async fn service_off(&self) -> Result<()> {
        if let Some(posting) = self.posting {
            posting
                .set_enabled(false)
                .await
                .map_err(|error| graphql_error(RefusalCode::Internal, error.to_string()))?;
            posting.run_ended().await;
        }
        Ok(())
    }

    async fn rebuild(&self) -> Result<()> {
        rebuild_posting_dialers(self.config, self.handle).await
    }

    async fn save_off(&self) -> Result<()> {
        switch_posting_back_off(self.config, self.db).await
    }
}

// Off, the posting service is told first and its run under way is waited
// for to end, after the article in flight, before the dialers go. On, the
// service is told last, once the dialers exist. When a step of switching on
// fails, the state is put back to posting never switched on: posting saved
// off, the service told off if it was told on, and the routes and dialers
// rebuilt for posting off; the step's error is returned.
async fn switch_posting(steps: &impl PostingSwitchSteps, enabled: bool) -> Result<()> {
    if !enabled {
        steps.service_off().await?;
        return steps.rebuild().await;
    }
    let mut told_on = false;
    let switched = match steps.rebuild().await {
        Ok(()) => {
            told_on = true;
            steps.service_on().await
        }
        Err(error) => Err(error),
    };
    let Err(error) = switched else {
        return Ok(());
    };
    undo_posting_on(steps, told_on).await;
    Err(error)
}

// Put back the state of posting never switched on. Each step is tried even
// when one before it failed; a failure is logged, and the error the caller
// returns stays the one that failed the switch.
async fn undo_posting_on(steps: &impl PostingSwitchSteps, told_on: bool) {
    if let Err(error) = steps.save_off().await {
        tracing::warn!(error = %error.message, "posting could not be saved off after switching it on failed");
    }
    if told_on && let Err(error) = steps.service_off().await {
        tracing::warn!(error = %error.message, "the posting service could not be told off after switching it on failed");
    }
    if let Err(error) = steps.rebuild().await {
        tracing::warn!(error = %error.message, "the routes could not be rebuilt for posting off after switching it on failed");
    }
}

// The route reload and the new pool generation the posting switch needs.
async fn rebuild_posting_dialers(config: &SharedConfig, handle: &SchedulerHandle) -> Result<()> {
    if let Some(runtime) = handle.proxy_runtime() {
        let _guard = runtime.mutations.lock().await;
        runtime
            .reload()
            .await
            .map_err(|error| graphql_error(RefusalCode::Internal, error.to_string()))?;
    }
    weaver_server_core::runtime::rebuild_nntp_from_config(config, handle)
        .await
        .map_err(|error| graphql_error(RefusalCode::Internal, error.to_string()))?;
    Ok(())
}

// Posting saved off again, in the database and in memory, after switching
// it on failed.
async fn switch_posting_back_off(config: &SharedConfig, db: &Database) -> Result<()> {
    let db = db.clone();
    spawn_blocking_db(
        "settings.mutation.update_settings.posting_back_off",
        move || {
            db.save_posting_config(weaver_server_core::settings::PostingConfig { enabled: false })
        },
    )
    .await?;
    config.write().await.posting.enabled = false;
    Ok(())
}

fn normalize_settings_path_update(input: &MaybeUndefined<String>) -> MaybeUndefined<String> {
    match input {
        MaybeUndefined::Undefined => MaybeUndefined::Undefined,
        MaybeUndefined::Null => MaybeUndefined::Null,
        MaybeUndefined::Value(value) => {
            let trimmed = value.trim();
            if trimmed.is_empty() {
                MaybeUndefined::Null
            } else {
                MaybeUndefined::Value(trimmed.to_string())
            }
        }
    }
}

// The working and complete folders a save names, each in place of the one
// saved now.
async fn check_job_folders(
    config: &SharedConfig,
    intermediate: &MaybeUndefined<String>,
    complete: &MaybeUndefined<String>,
) -> Result<()> {
    let (saved_intermediate, saved_complete) = {
        let config = config.read().await;
        (config.intermediate_dir(), config.complete_dir())
    };
    for (named, saved) in [
        (intermediate, saved_intermediate),
        (complete, saved_complete),
    ] {
        if let MaybeUndefined::Value(named) = named {
            take_job_folder(named, Some(saved.as_str()))
                .await
                .map_err(|refused| invalid_input(refused.to_string()))?;
        }
    }
    Ok(())
}

#[derive(Debug, Clone)]
struct NormalizedWatchFolderSettingsInput {
    mode: Option<WatchFolderMode>,
    path: MaybeUndefined<String>,
    poll_interval_secs: Option<u64>,
    stability_secs: Option<u64>,
    category_from_subfolders: Option<bool>,
    scanning_paused: Option<bool>,
}

fn normalize_watch_folder_update(
    input: WatchFolderSettingsInput,
) -> Result<NormalizedWatchFolderSettingsInput> {
    let mode = input
        .mode
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(|value| {
            WatchFolderMode::parse(value)
                .ok_or_else(|| invalid_input("watch_folder.mode must be off, polling, or realtime"))
        })
        .transpose()?;
    if input.poll_interval_secs == Some(0) {
        return Err(invalid_input(
            "watch_folder.poll_interval_secs must be greater than 0",
        ));
    }
    Ok(NormalizedWatchFolderSettingsInput {
        mode,
        path: normalize_settings_path_update(&input.path),
        poll_interval_secs: input.poll_interval_secs,
        stability_secs: input.stability_secs,
        category_from_subfolders: input.category_from_subfolders,
        scanning_paused: input.scanning_paused,
    })
}

fn apply_watch_folder_update(
    config: &mut WatchFolderConfig,
    update: &NormalizedWatchFolderSettingsInput,
) {
    if let Some(mode) = update.mode {
        config.mode = mode;
    }
    match &update.path {
        MaybeUndefined::Undefined => {}
        MaybeUndefined::Null => config.path = None,
        MaybeUndefined::Value(path) => config.path = Some(path.clone()),
    }
    if let Some(value) = update.poll_interval_secs {
        config.poll_interval_secs = value;
    }
    if let Some(value) = update.stability_secs {
        config.stability_secs = value;
    }
    if let Some(value) = update.category_from_subfolders {
        config.category_from_subfolders = value;
    }
    if let Some(value) = update.scanning_paused {
        config.scanning_paused = value;
    }
}

fn apply_duplicate_policy_update(
    policy: &mut weaver_server_core::jobs::DuplicatePolicy,
    update: &DuplicatePolicySettingsInput,
) {
    if let Some(value) = update.strict_active_or_success {
        policy.strict_active_or_success = value.into();
    }
    if let Some(value) = update.strict_failed_or_cancelled {
        policy.strict_failed_or_cancelled = value.into();
    }
    if let Some(value) = update.article_layout_active_or_success {
        policy.article_layout_active_or_success = value.into();
    }
    if let Some(value) = update.article_layout_failed_or_cancelled {
        policy.article_layout_failed_or_cancelled = value.into();
    }
    if let Some(value) = update.article_set {
        policy.article_set = value.into();
    }
    if let Some(value) = update.normalized_name {
        policy.normalized_name = value.into();
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use tokio::sync::{RwLock, oneshot};

    use weaver_server_api_core::observability::{
        persist_then_update_config, with_timed_config_read,
    };

    use super::*;

    // A lock or an overlap is a conflict, a taken name is taken, and an
    // unknown id is not found. Each keeps its sentence.
    #[test]
    fn each_tracker_rule_refusal_carries_the_code_of_its_kind() {
        use weaver_server_core::settings::repository::TrackerRuleRefusal;
        let cases = [
            (
                TrackerRuleRefusal::Locked(tracker_file::LockFault::Field {
                    field: tracker_file::RuleField::Pex,
                    tracker: "Example".into(),
                }),
                "CONFLICT",
            ),
            (TrackerRuleRefusal::NameTaken("Linux".into()), "NAME_TAKEN"),
            (
                TrackerRuleRefusal::Covered {
                    pattern: "*.example.org".into(),
                    by: "Linux".into(),
                },
                "CONFLICT",
            ),
            (TrackerRuleRefusal::NotFound(7), "NOT_FOUND"),
        ];
        for (refusal, code) in cases {
            let message = refusal.to_string();
            let refused = tracker_rule_refusal(refusal);
            assert_eq!(refused.message, message);
            assert_eq!(
                refused.extensions().get("code"),
                Some(&graphql_turbo::Value::from(code))
            );
        }
    }

    // A posting switch whose steps act on a record of the state they leave:
    // the setting, the service, and the routes as last built. `fail` names
    // the step that fails, on its first call.
    #[derive(Default)]
    struct SwitchDouble {
        state: std::sync::Mutex<SwitchState>,
        fail: Option<&'static str>,
    }

    #[derive(Debug, Clone, Default, PartialEq, Eq)]
    struct SwitchState {
        setting_on: bool,
        service_on: bool,
        // Whether the routes were last built with posting on; `None` before
        // any build.
        routes_on: Option<bool>,
        calls: Vec<&'static str>,
    }

    impl SwitchDouble {
        // The setting was saved on before the switch, as the mutation saves
        // it; the routes are as posting off built them.
        fn saved_on(fail: &'static str) -> Self {
            Self {
                state: std::sync::Mutex::new(SwitchState {
                    setting_on: true,
                    routes_on: Some(false),
                    ..SwitchState::default()
                }),
                fail: Some(fail),
            }
        }

        fn step(&self, name: &'static str, apply: impl FnOnce(&mut SwitchState)) -> Result<()> {
            let mut state = self.state.lock().unwrap();
            let first = !state.calls.contains(&name);
            state.calls.push(name);
            if first && self.fail == Some(name) {
                return Err(graphql_error(
                    RefusalCode::Internal,
                    format!("{name} failed"),
                ));
            }
            apply(&mut state);
            Ok(())
        }

        fn state(&self) -> SwitchState {
            self.state.lock().unwrap().clone()
        }
    }

    impl PostingSwitchSteps for SwitchDouble {
        async fn service_on(&self) -> Result<()> {
            self.step("service_on", |state| state.service_on = true)
        }

        async fn service_off(&self) -> Result<()> {
            self.step("service_off", |state| state.service_on = false)
        }

        async fn rebuild(&self) -> Result<()> {
            self.step("rebuild", |state| state.routes_on = Some(state.setting_on))
        }

        async fn save_off(&self) -> Result<()> {
            self.step("save_off", |state| state.setting_on = false)
        }
    }

    // The state posting switched on and failed leaves: the same as posting
    // never switched on.
    fn never_switched_on(calls: Vec<&'static str>) -> SwitchState {
        SwitchState {
            setting_on: false,
            service_on: false,
            routes_on: Some(false),
            calls,
        }
    }

    // The routes fail to build after the setting was saved on: posting is
    // saved off again and the routes are built again for posting off; the
    // service was never told on. The error is the build's.
    #[tokio::test]
    async fn a_failed_build_when_switching_posting_on_leaves_it_never_switched_on() {
        let steps = SwitchDouble::saved_on("rebuild");
        let error = switch_posting(&steps, true).await.unwrap_err();
        assert_eq!(error.message, "rebuild failed");
        assert_eq!(
            steps.state(),
            never_switched_on(vec!["rebuild", "save_off", "rebuild"])
        );
    }

    // The service refuses to come on after the routes were built for posting
    // on: posting is saved off, the service told off, and the routes built
    // again for posting off. The error is the service's.
    #[tokio::test]
    async fn a_failed_service_start_when_switching_posting_on_leaves_it_never_switched_on() {
        let steps = SwitchDouble::saved_on("service_on");
        let error = switch_posting(&steps, true).await.unwrap_err();
        assert_eq!(error.message, "service_on failed");
        assert_eq!(
            steps.state(),
            never_switched_on(vec![
                "rebuild",
                "service_on",
                "save_off",
                "service_off",
                "rebuild"
            ])
        );
    }

    // Switching on with every step working builds the routes for posting on
    // and then tells the service; switching off tells the service first.
    #[tokio::test]
    async fn switching_posting_on_and_off_runs_its_steps_in_order() {
        let steps = SwitchDouble::saved_on("none");
        switch_posting(&steps, true).await.unwrap();
        let on = steps.state();
        assert!(on.setting_on && on.service_on);
        assert_eq!(on.routes_on, Some(true));
        assert_eq!(on.calls, ["rebuild", "service_on"]);

        steps.state.lock().unwrap().setting_on = false;
        switch_posting(&steps, false).await.unwrap();
        let off = steps.state();
        assert!(!off.service_on);
        assert_eq!(off.routes_on, Some(false));
        assert_eq!(
            off.calls,
            ["rebuild", "service_on", "service_off", "rebuild"]
        );
    }

    fn test_config() -> SharedConfig {
        Arc::new(RwLock::new(weaver_server_core::settings::Config {
            seeding: None,
            upload_cap: None,
            torrent: Default::default(),
            posting: Default::default(),
            data_dir: "/tmp/weaver".to_string(),
            hardware_profile: None,
            intermediate_dir: None,
            complete_dir: None,
            servers: vec![],
            categories: vec![],
            retry: None,
            bandwidth: Default::default(),
            cleanup_after_extract: None,
            delete_failed_job_files: None,
            history_retention_days: None,
            propagation_delay_secs: None,
            max_concurrent_nzbs: None,
            watch_folder: weaver_server_core::watch_folder::WatchFolderConfig::default(),
            duplicate_policy: weaver_server_core::jobs::DuplicatePolicy::default(),
            direct_store: None,
            delivery_naming: None,
            metrics: Default::default(),
            config_path: None,
        }))
    }

    #[tokio::test]
    async fn slow_persist_does_not_block_settings_reads() {
        let config = test_config();
        let (release_tx, release_rx) = oneshot::channel();

        let update_task = tokio::spawn({
            let config = config.clone();
            async move {
                persist_then_update_config(
                    &config,
                    "tests.settings.persist_then_update",
                    async move {
                        release_rx.await.expect("release signal should arrive");
                        Ok(())
                    },
                    |cfg| {
                        cfg.propagation_delay_secs = Some(42);
                    },
                )
                .await
                .expect("settings update should succeed");
            }
        });

        tokio::task::yield_now().await;

        let read_result = with_timed_config_read(&config, "tests.settings.read", |cfg| {
            cfg.propagation_delay_secs
        })
        .await;
        assert_eq!(read_result, None);

        release_tx
            .send(())
            .expect("update task should still be waiting");
        update_task
            .await
            .expect("update task should finish cleanly");
    }
}
