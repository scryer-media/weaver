// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Whether this server offers scripts, and why a script is not started.

use super::database::PostprocDatabase;
use super::model::PostProcessingSettings;

// Whether scripts are part of what this server offers. Decided once, by
// platform, and held by the script runtime for the life of the database.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum ScriptOffer {
    Offered,
    NotOfferedOnPlatform,
}

impl ScriptOffer {
    // The one place the platform decides. Everything else asks the runtime.
    pub fn here() -> Self {
        Self::on(cfg!(any(target_os = "android", target_os = "ios")))
    }

    fn on(phone_app: bool) -> Self {
        if phone_app {
            Self::NotOfferedOnPlatform
        } else {
            Self::Offered
        }
    }
}

impl Default for ScriptOffer {
    fn default() -> Self {
        Self::here()
    }
}

// Why no script is started.
#[derive(Debug, Clone, Copy, Eq, PartialEq, thiserror::Error)]
pub enum ExecutionRefusal {
    #[error("scripts are not offered on this platform")]
    NotOfferedOnPlatform,
    #[error("WEAVER_STRICT_SECURITY=1 refuses post-processing script execution")]
    StrictSecurity,
    #[error("post-processing script execution is disabled")]
    Disabled,
}

pub fn execution_refusal(
    offer: ScriptOffer,
    settings: &PostProcessingSettings,
    strict_security: bool,
) -> Option<ExecutionRefusal> {
    match offer {
        ScriptOffer::NotOfferedOnPlatform => return Some(ExecutionRefusal::NotOfferedOnPlatform),
        ScriptOffer::Offered => {}
    }
    if strict_security {
        // Refused at run time on purpose: a startup refusal would be a time bomb
        // for an operator who set the variable long after enabling scripts.
        return Some(ExecutionRefusal::StrictSecurity);
    }
    (!settings.execution_enabled).then_some(ExecutionRefusal::Disabled)
}

// Why nothing may be started now, or `None` when scripts may run. Every
// launch, of every kind, asks this before it takes a slot, makes scratch
// files or starts a process.
pub fn launch_refusal<D: PostprocDatabase>(
    db: &D,
    settings: &PostProcessingSettings,
) -> Option<ExecutionRefusal> {
    execution_refusal(
        db.script_runtime().offer(),
        settings,
        super::executor::strict_security_enabled(),
    )
}

// What `db`'s server offers, for a caller that only reports it.
pub fn script_offer<D: PostprocDatabase>(db: &D) -> ScriptOffer {
    db.script_runtime().offer()
}

// The refusal that holds whatever the settings say, for a change to the
// script settings themselves.
pub fn require_offered<D: PostprocDatabase>(db: &D) -> Result<(), ExecutionRefusal> {
    match db.script_runtime().offer() {
        ScriptOffer::Offered => Ok(()),
        ScriptOffer::NotOfferedOnPlatform => Err(ExecutionRefusal::NotOfferedOnPlatform),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scripts_are_offered_everywhere_but_in_the_phone_apps() {
        assert_eq!(ScriptOffer::on(false), ScriptOffer::Offered);
        assert_eq!(ScriptOffer::on(true), ScriptOffer::NotOfferedOnPlatform);
        #[cfg(not(any(target_os = "android", target_os = "ios")))]
        assert_eq!(ScriptOffer::here(), ScriptOffer::Offered);
    }

    #[test]
    fn a_platform_without_scripts_refuses_before_any_setting_is_looked_at() {
        let on = PostProcessingSettings {
            execution_enabled: true,
            ..Default::default()
        };
        for strict in [false, true] {
            assert_eq!(
                execution_refusal(ScriptOffer::NotOfferedOnPlatform, &on, strict),
                Some(ExecutionRefusal::NotOfferedOnPlatform)
            );
        }
        assert_eq!(execution_refusal(ScriptOffer::Offered, &on, false), None);
    }
}
