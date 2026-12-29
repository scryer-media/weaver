// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::sync::{Arc, OnceLock};

use graphql_turbo::extensions::{
    Extension, ExtensionContext, ExtensionFactory, NextExecute, NextParseQuery,
};
use graphql_turbo::parser::types::{ExecutableDocument, OperationType};
use graphql_turbo::{
    BoxFuture, Context, Data, Error, ErrorExtensions, Guard, Response, Result, ServerResult,
    Variables,
};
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
        JobOutputFiles => "jobOutputFiles",
    }
}

/// The kind of the operation a script run asks, for [`script_run_verdict`]. A
/// guard is not told it by the library. Without it a run is refused.
struct ScriptRunOperation(OperationType);

/// Gives the guards the [`ScriptRunOperation`] of a script run's request. Every
/// other request is passed on as it came.
pub(crate) struct ScriptRunOperations;

impl ExtensionFactory for ScriptRunOperations {
    fn create(&self) -> Arc<dyn Extension> {
        Arc::new(RequestDocument::default())
    }
}

// The document of one request, once it is parsed.
#[derive(Default)]
struct RequestDocument(OnceLock<Arc<ExecutableDocument>>);

impl RequestDocument {
    // The kind of the operation that runs. It is validated by then, so a
    // request that names none has only one.
    fn operation(&self, name: Option<&str>) -> Option<OperationType> {
        let mut operations = self.0.get()?.operations.iter();
        let (_, operation) = match name {
            Some(name) => operations.find(|(candidate, _)| {
                candidate.is_some_and(|candidate| candidate.as_str() == name)
            }),
            None => match (operations.next(), operations.next()) {
                (Some(only), None) => Some(only),
                (Some(_), Some(_)) | (None, _) => None,
            },
        }?;
        Some(operation.node.ty)
    }
}

fn is_script_run(ctx: &ExtensionContext<'_>) -> bool {
    matches!(ctx.data_opt::<CallerScope>(), Some(CallerScope::ScriptRun))
}

impl Extension for RequestDocument {
    fn parse_query<'a>(
        &'a self,
        ctx: &'a ExtensionContext<'_>,
        query: &'a str,
        variables: &'a Variables,
        next: NextParseQuery<'a>,
    ) -> BoxFuture<'a, ServerResult<Arc<ExecutableDocument>>> {
        Box::pin(async move {
            let document = next.run(ctx, query, variables).await?;
            if is_script_run(ctx) {
                self.0.get_or_init(|| document.clone());
            }
            Ok(document)
        })
    }

    fn execute<'a>(
        &'a self,
        ctx: &'a ExtensionContext<'_>,
        operation_name: Option<&'a str>,
        next: NextExecute<'a>,
    ) -> BoxFuture<'a, Response> {
        Box::pin(async move {
            match self.operation(operation_name) {
                Some(kind) => {
                    let mut data = Data::default();
                    data.insert(ScriptRunOperation(kind));
                    next.run_with_data(ctx, operation_name, data).await
                }
                None => next.run(ctx, operation_name).await,
            }
        })
    }

    // So no field pays for a hook that does nothing.
    fn has_resolve(&self) -> bool {
        false
    }
}

// The only general queries exposed to run credentials: the two lists, and
// the details of the one job the run is about. The unguarded `scriptRun`
// field separately checks the live run and scopes its callbacks.
fn script_run_verdict(ctx: &Context<'_>) -> Result<()> {
    let allowed = matches!(
        ctx.data_opt::<ScriptRunOperation>(),
        Some(ScriptRunOperation(OperationType::Query))
    ) && match ScriptRunQuery::named(ctx.field().name()) {
        Some(ScriptRunQuery::QueueItems | ScriptRunQuery::HistoryItems) => true,
        Some(
            ScriptRunQuery::JobDetailSnapshot
            | ScriptRunQuery::JobTimeline
            | ScriptRunQuery::JobEvents
            | ScriptRunQuery::JobOutputFiles,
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

fn linked_app_refused() -> graphql_turbo::Error {
    graphql_error(
        RefusalCode::Forbidden,
        "a linked app cannot make this change",
    )
}

// An administrator who typed the password lately. For a change that needs it
// only for what it holds, its resolver asks this once it knows.
pub(crate) async fn require_fresh_admin(ctx: &Context<'_>) -> Result<()> {
    AdminGuard.check(ctx).await?;
    let security = ctx
        .data::<weaver_server_core::security::RuntimeSecurityConfig>()
        .map_err(|_| internal_error("missing runtime security"))?;
    let identity = ctx.data_opt::<CallerIdentity>();
    match identity {
        // A linked app never passes, whatever the access mode: what it made
        // here, an API key above all, would outlive the removal of its link.
        Some(CallerIdentity::OauthGrant(_)) => return Err(linked_app_refused()),
        Some(
            CallerIdentity::Local(_)
            | CallerIdentity::Jwt(_)
            | CallerIdentity::ApiKey(_)
            | CallerIdentity::ScriptRun(_)
            | CallerIdentity::Device
            | CallerIdentity::PairedDevice(_),
        )
        | None => {}
    }
    if !security.authenticated_access_mode() {
        return Ok(());
    }
    let hash = match identity.ok_or_else(|| internal_error("missing caller identity"))? {
        // A machine credential, and the app this server runs in, have no
        // password to have typed recently. Nor does a device paired with
        // that app.
        CallerIdentity::ApiKey(_) | CallerIdentity::Device | CallerIdentity::PairedDevice(_) => {
            return Ok(());
        }
        CallerIdentity::OauthGrant(_) => return Err(linked_app_refused()),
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
