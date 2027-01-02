// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use weaver_server_api_core::observability::{spawn_blocking_with, state_error};
use weaver_server_api_core::refusal_code::RefusalCode;

use crate::settings::types::GeneralSettings;
use graphql_turbo::{Context, Object, Result};
use weaver_server_api_core::auth::AdminGuard;
use weaver_server_api_core::observability::with_timed_config_read;
use weaver_server_core::settings::SettingsArchivePasswordsQueries;
use weaver_server_core::settings::SettingsSchedulesQueries;
use weaver_server_core::settings::SharedConfig;
use weaver_server_core::settings::repository::SettingsRepositoryQueries;
use weaver_server_core::torrents::queries::TorrentsQueries;
use weaver_server_core::{Database, SchedulerHandle};

// What the hardware profile is worked out for.
weaver_server_api_core::selected_field::selected_fields! {
    HardwareProfileField of "HardwareProfileSettings" {
        Options => "options",
    }
}

// What a tracker rule is read for beside its row.
weaver_server_api_core::selected_field::selected_fields! {
    TrackerRuleField of "TrackerRule" {
        HostPatterns => "hostPatterns",
        ArchivePasswordCount => "archivePasswordCount",
    }
}

// What a tracker rule's certificate is read for.
weaver_server_api_core::selected_field::selected_fields! {
    TrackerRuleCertificateField of "TrackerRule" {
        HasSsl => "hasSsl",
        SslSubject => "sslSubject",
        SslNotAfter => "sslNotAfter",
    }
}

#[derive(Default)]
pub struct SettingsQuery;

#[Object]
impl SettingsQuery {
    #[graphql(guard = "AdminGuard")]
    async fn web_appearance(
        &self,
        ctx: &Context<'_>,
    ) -> Result<crate::settings::appearance::WebAppearance> {
        Ok(ctx
            .data::<crate::settings::appearance::AppearanceStore>()?
            .current())
    }

    /// The confirmations the operator asked not to be shown again, by the
    /// web's ids.
    #[graphql(guard = "AdminGuard")]
    async fn dismissed_confirmations(&self, ctx: &Context<'_>) -> Result<Vec<String>> {
        Ok(ctx
            .data::<crate::settings::confirmations::DismissedConfirmations>()?
            .current())
    }

    #[graphql(guard = "AdminGuard")]
    async fn archive_password_settings(
        &self,
        ctx: &Context<'_>,
    ) -> Result<weaver_server_api_types::settings::types::ArchivePasswordSettings> {
        let db = ctx.data::<Database>()?.clone();
        let (has_passwords, password_file) =
            spawn_blocking_with(move || db.archive_password_settings(), state_error).await?;
        Ok(
            weaver_server_api_types::settings::types::ArchivePasswordSettings {
                has_passwords,
                password_file,
            },
        )
    }

    /// Get general settings.
    #[graphql(guard = "AdminGuard")]
    async fn settings(&self, ctx: &Context<'_>) -> Result<GeneralSettings> {
        let config = ctx.data::<SharedConfig>()?;
        Ok(
            with_timed_config_read(config, "settings.query.settings", |cfg| {
                GeneralSettings::from(cfg)
            })
            .await,
        )
    }
    /// The hardware profile in force, and the profiles this machine can
    /// honour. Judged against the machine as probed at startup, the same
    /// probe the running limits were derived from.
    #[graphql(guard = "AdminGuard")]
    async fn hardware_profile(
        &self,
        ctx: &Context<'_>,
    ) -> Result<weaver_server_api_types::settings::types::HardwareProfileSettings> {
        let config = ctx.data::<SharedConfig>()?;
        let handle = ctx.data::<SchedulerHandle>()?;
        let system = ctx.data::<weaver_server_api_core::context::SystemRuntimeContext>()?;
        let probe = system
            .profile
            .read()
            .map_err(|_| {
                weaver_server_api_core::auth::graphql_error(
                    RefusalCode::Internal,
                    "system profile unavailable",
                )
            })?
            .clone();

        let selected = with_timed_config_read(config, "settings.query.hardwareProfile", |cfg| {
            cfg.hardware_profile
        })
        .await;

        Ok(
            weaver_server_api_types::settings::types::HardwareProfileSettings::resolve(
                selected,
                &probe,
                handle,
                HardwareProfileField::Options.asked(&ctx.look_ahead()),
            ),
        )
    }

    /// Whether first-run setup is still owed to this install.
    #[graphql(guard = "AdminGuard")]
    async fn first_run_setup(
        &self,
        ctx: &Context<'_>,
    ) -> Result<crate::settings::first_run::FirstRunSetup> {
        let db = ctx.data::<Database>()?;
        let config = ctx.data::<SharedConfig>()?;
        crate::settings::first_run::status(db, config).await
    }

    /// Whether this install is owed the notice about moving to the 0.12.0
    /// access model, and what it needs to say where.
    #[graphql(guard = "AdminGuard")]
    async fn security_upgrade_notice(
        &self,
        ctx: &Context<'_>,
    ) -> Result<crate::settings::security_upgrade_notice::SecurityUpgradeNotice> {
        let db = ctx.data::<Database>()?;
        let security = ctx.data::<weaver_server_core::security::RuntimeSecurityConfig>()?;
        let auth_cache = ctx.data::<weaver_server_core::auth::LoginAuthCache>()?;
        crate::settings::security_upgrade_notice::status(db, security, auth_cache).await
    }

    #[graphql(guard = "AdminGuard")]
    async fn tracker_rules(
        &self,
        ctx: &Context<'_>,
    ) -> Result<Vec<weaver_server_api_types::settings::types::TrackerRule>> {
        let db = ctx.data::<Database>()?.clone();
        let selected = ctx.look_ahead();
        let hosts = TrackerRuleField::HostPatterns.asked(&selected);
        let certificate = TrackerRuleCertificateField::any_asked(&selected);
        let passwords = TrackerRuleField::ArchivePasswordCount.asked(&selected);
        spawn_blocking_with(
            move || {
                let rules = db.tracker_rules_for_display(hosts, certificate, passwords)?;
                Ok(rules.into_iter().map(Into::into).collect())
            },
            state_error,
        )
        .await
    }

    /// Every host a torrent has announced to, which a tracker rule's host is
    /// picked from.
    #[graphql(guard = "AdminGuard")]
    async fn tracker_hosts(&self, ctx: &Context<'_>) -> Result<Vec<String>> {
        let db = ctx.data::<Database>()?.clone();
        spawn_blocking_with(move || db.list_tracker_hosts(), state_error).await
    }

    #[graphql(guard = "AdminGuard")]
    async fn schedules(
        &self,
        ctx: &Context<'_>,
    ) -> Result<Vec<weaver_server_api_types::settings::types::Schedule>> {
        let db = ctx.data::<Database>()?.clone();
        let entries: Vec<weaver_server_core::bandwidth::ScheduleEntry> =
            spawn_blocking_with(move || db.list_schedules(), state_error).await?;
        Ok(entries
            .into_iter()
            .map(weaver_server_api_types::settings::types::Schedule::from)
            .collect())
    }
}
