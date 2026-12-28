// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use graphql_turbo::parser::types::OperationType;
use graphql_turbo::{Context, Error, ErrorExtensions, Guard, Result};
use weaver_server_core::auth::repository::AuthRepositoryQueries;
use weaver_server_core::post_processing::callbacks::PostProcessingCallbacksQueries;

use crate::auth::CallerIdentity;
use crate::refusal_code::RefusalCode;
use weaver_server_core::auth::CallerScope;

// The general queries a script run's token may ask.
crate::selected_field::selected_fields! {
    ScriptRunQuery of "QueryRoot" {
        QueueItems => "queueItems",
        HistoryItems => "historyItems",
        JobDetailSnapshot => "jobDetailSnapshot",
        JobTimeline => "jobTimeline",
        JobEvents => "jobEvents",
    }
}

// The only general queries exposed to run credentials: the two lists, and
// the details of the one job the run is about. The unguarded `scriptRun`
// field separately checks the live run and scopes its callbacks.
fn script_run_verdict(ctx: &Context<'_>) -> Result<()> {
    let allowed = ctx.query_env.prepared.operation.node.ty == OperationType::Query
        && match ScriptRunQuery::named(ctx.field().name()) {
            Some(ScriptRunQuery::QueueItems | ScriptRunQuery::HistoryItems) => true,
            Some(
                ScriptRunQuery::JobDetailSnapshot
                | ScriptRunQuery::JobTimeline
                | ScriptRunQuery::JobEvents,
            ) => asks_for_own_job(ctx),
            None => false,
        };
    if allowed {
        Ok(())
    } else {
        Err(graphql_error(
            RefusalCode::NotAllowedForScriptRun,
            "a script run's token may only read queueItems, historyItems, its own job's details and its own scriptRun",
        ))
    }
}

// Whether the field's `jobId` is the job the calling run is about. A run
// about no job, or one that has ended, has no job of its own.
fn asks_for_own_job(ctx: &Context<'_>) -> bool {
    let Some(CallerIdentity::ScriptRun(run_id)) = ctx.data_opt::<CallerIdentity>() else {
        return false;
    };
    let own = ctx
        .data_opt::<weaver_server_core::Database>()
        .and_then(|db| db.live_script_run(run_id))
        .and_then(|run| run.job_id);
    let asked = ctx.field().arguments().ok().and_then(|arguments| {
        arguments
            .into_iter()
            .find(|(name, _)| name.as_str() == "jobId")
            .and_then(|(_, value)| match value {
                graphql_turbo::Value::Number(number) => number.as_u64(),
                _ => None,
            })
    });
    own.is_some() && own == asked
}

pub struct ReadGuard;

impl Guard for ReadGuard {
    async fn check(&self, ctx: &Context<'_>) -> Result<()> {
        let scope = ctx
            .data::<CallerScope>()
            .map_err(|_| internal_error("missing caller scope"))?;
        if *scope == CallerScope::ScriptRun {
            return script_run_verdict(ctx);
        }
        if scope.can_read() {
            Ok(())
        } else {
            Err(graphql_error(RefusalCode::Forbidden, "read scope required"))
        }
    }
}

pub struct AdminGuard;

impl Guard for AdminGuard {
    async fn check(&self, ctx: &Context<'_>) -> Result<()> {
        let scope = ctx
            .data::<CallerScope>()
            .map_err(|_| internal_error("missing caller scope"))?;
        if *scope == CallerScope::ScriptRun {
            return script_run_verdict(ctx);
        }
        if scope.is_admin() {
            Ok(())
        } else {
            Err(graphql_error(
                RefusalCode::Forbidden,
                "admin scope required",
            ))
        }
    }
}

// The app this server runs in, and nobody else.
pub struct DeviceGuard;

impl Guard for DeviceGuard {
    async fn check(&self, ctx: &Context<'_>) -> Result<()> {
        AdminGuard.check(ctx).await?;
        match ctx.data_opt::<CallerIdentity>() {
            Some(CallerIdentity::Device) => Ok(()),
            Some(
                CallerIdentity::Local(_)
                | CallerIdentity::Jwt(_)
                | CallerIdentity::ApiKey(_)
                | CallerIdentity::ScriptRun(_)
                | CallerIdentity::OauthGrant(_)
                | CallerIdentity::PairedDevice(_),
            )
            | None => Err(graphql_error(
                RefusalCode::Forbidden,
                "only the app that runs Weaver can do this",
            )),
        }
    }
}

pub struct ControlGuard;

pub struct FreshAdminGuard;

impl Guard for FreshAdminGuard {
    async fn check(&self, ctx: &Context<'_>) -> Result<()> {
        require_fresh_admin(ctx).await
    }
}

// An administrator who typed the password lately. For a change that needs it
// only for what it holds, its resolver asks this once it knows.
pub(crate) async fn require_fresh_admin(ctx: &Context<'_>) -> Result<()> {
    AdminGuard.check(ctx).await?;
    let security = ctx
        .data::<weaver_server_core::security::RuntimeSecurityConfig>()
        .map_err(|_| internal_error("missing runtime security"))?;
    if !security.authenticated_access_mode() {
        return Ok(());
    }
    let identity = ctx
        .data::<CallerIdentity>()
        .map_err(|_| internal_error("missing caller identity"))?;
    let hash = match identity {
        // A machine credential, and the app this server runs in, have no
        // password to have typed recently. Nor does a device paired with
        // that app.
        CallerIdentity::ApiKey(_) | CallerIdentity::Device | CallerIdentity::PairedDevice(_) => {
            return Ok(());
        }
        // A linked app never passes: what it made here, an API key above
        // all, would outlive the removal of its link.
        CallerIdentity::OauthGrant(_) => {
            return Err(graphql_error(
                RefusalCode::Forbidden,
                "a linked app cannot make this change",
            ));
        }
        CallerIdentity::Local(_) | CallerIdentity::ScriptRun(_) => {
            return Err(graphql_error(
                RefusalCode::ReauthRequired,
                "recent password verification required",
            ));
        }
        CallerIdentity::Jwt(hash) => hash,
    };
    let token_hash: String = hash.iter().map(|byte| format!("{byte:02x}")).collect();
    let db = ctx
        .data::<weaver_server_core::Database>()
        .map_err(|_| internal_error("missing database"))?;
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64;
    let verified_at = db
        .browser_session_password_verified_at(&token_hash, now)
        .map_err(|error| internal_error(error.to_string()))?;
    if verified_at.is_none_or(|then| then > now || now - then >= 15 * 60) {
        return Err(graphql_error(
            RefusalCode::ReauthRequired,
            "recent password verification required",
        ));
    }
    Ok(())
}

impl Guard for ControlGuard {
    async fn check(&self, ctx: &Context<'_>) -> Result<()> {
        let scope = ctx
            .data::<CallerScope>()
            .map_err(|_| internal_error("missing caller scope"))?;
        if *scope == CallerScope::ScriptRun {
            return script_run_verdict(ctx);
        }
        if scope.can_control() {
            Ok(())
        } else {
            Err(graphql_error(
                RefusalCode::Forbidden,
                "control scope required",
            ))
        }
    }
}

pub fn graphql_error(code: RefusalCode, message: impl Into<String>) -> Error {
    Error::new(message.into()).extend_with(|_, ext| {
        ext.set("code", code.as_str());
    })
}

// The caller's input was refused, worded as given.
pub fn invalid_input(message: impl Into<String>) -> Error {
    graphql_error(RefusalCode::InvalidInput, message)
}

// What the caller named does not exist, worded as given.
pub fn not_found(message: impl Into<String>) -> Error {
    graphql_error(RefusalCode::NotFound, message)
}

pub fn internal_error(message: impl Into<String>) -> Error {
    graphql_error(
        RefusalCode::Internal,
        format!("internal: {}", message.into()),
    )
}
