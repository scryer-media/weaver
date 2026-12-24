// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The one-time notice for an install still on the access settings from
// before 0.12.0.
//
// Upgrading never changes who gets in, so such an install carries on exactly
// as before and nothing in the interface says a simpler model exists, or that
// moving to it is a restart with one environment variable. The notice says so
// once. Whether it has been seen is kept here rather than in the browser, so
// a second browser is not told again; moving the install to the new model
// ends it too, because the notice has nothing left to say.
//
// An install created since then can be on the older settings too, when its
// deployment asked for them (`WEAVER_TRUSTED_CIDRS` without
// `WEAVER_ACCESS_MODE`). It chose them knowingly and never had anything to
// upgrade from, so it is not told.

use async_graphql::SimpleObject;
use weaver_server_core::Database;
use weaver_server_core::auth::LoginAuthCache;
use weaver_server_core::runtime::environment::detect_runtime_environment;
use weaver_server_core::security::{
    InstallGeneration, RuntimeSecurityConfig, SETTING_INSTALL_GENERATION,
};
use weaver_server_core::settings::persistence::SettingsPersistenceQueries;
use weaver_server_core::settings::queries::SettingsQueries;

use crate::observability::spawn_blocking_db;

const SETTING_SECURITY_UPGRADE_NOTICE: &str = "security_upgrade_notice";
const NOTICE_DISMISSED: &str = "dismissed";

#[derive(Debug, Clone, SimpleObject)]
pub struct SecurityUpgradeNotice {
    /// Whether the browser should show the notice.
    pub pending: bool,
    /// `native`, `docker` or `container`: where the variable has to be set.
    pub deployment: String,
    /// `linux`, `macos`, `windows` or `unknown`.
    pub operating_system: String,
    /// Whether a login exists. Without one, moving opens setup to create it.
    pub login_enabled: bool,
}

fn pending(
    legacy_access: bool,
    generation: Option<InstallGeneration>,
    stored: Option<&str>,
) -> bool {
    legacy_access
        && generation != Some(InstallGeneration::Authenticated)
        && stored != Some(NOTICE_DISMISSED)
}

fn notice(pending: bool, auth_cache: &LoginAuthCache) -> SecurityUpgradeNotice {
    let environment = detect_runtime_environment();
    SecurityUpgradeNotice {
        pending,
        deployment: environment.deployment.as_str().to_string(),
        operating_system: environment.operating_system.as_str().to_string(),
        login_enabled: auth_cache.snapshot().is_some(),
    }
}

pub(crate) async fn status(
    db: &Database,
    security: &RuntimeSecurityConfig,
    auth_cache: &LoginAuthCache,
) -> async_graphql::Result<SecurityUpgradeNotice> {
    let legacy_access = !security.authenticated_access_mode();
    let (generation, stored) = if legacy_access {
        let db = db.clone();
        spawn_blocking_db("settings.security_upgrade_notice.read", move || {
            Ok::<_, weaver_server_core::StateError>((
                db.get_setting(SETTING_INSTALL_GENERATION)?
                    .as_deref()
                    .and_then(InstallGeneration::from_stored),
                db.get_setting(SETTING_SECURITY_UPGRADE_NOTICE)?,
            ))
        })
        .await?
    } else {
        (None, None)
    };
    Ok(notice(
        pending(legacy_access, generation, stored.as_deref()),
        auth_cache,
    ))
}

pub(crate) async fn dismiss(
    db: &Database,
    auth_cache: &LoginAuthCache,
) -> async_graphql::Result<SecurityUpgradeNotice> {
    let db = db.clone();
    spawn_blocking_db("settings.security_upgrade_notice.write", move || {
        db.set_setting(SETTING_SECURITY_UPGRADE_NOTICE, NOTICE_DISMISSED)
    })
    .await?;
    Ok(notice(false, auth_cache))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_an_install_on_the_older_settings_is_told() {
        assert!(pending(true, None, None));
        assert!(!pending(false, None, None));
    }

    #[test]
    fn an_install_created_on_the_older_settings_is_not_told() {
        assert!(!pending(true, Some(InstallGeneration::Authenticated), None));
    }

    #[test]
    fn a_dismissed_notice_never_returns() {
        assert!(!pending(true, None, Some(NOTICE_DISMISSED)));
    }
}
