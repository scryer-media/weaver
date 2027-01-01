// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use graphql_turbo::{Context, Error, Result, SimpleObject};
use weaver_server_core::Database;
use weaver_server_core::auth::one_time_codes::Secret;
use weaver_server_core::auth::{OneTimeCodeError, OneTimeCodes};

use weaver_server_api_core::auth::{graphql_error, internal_error};
use weaver_server_api_core::observability::{spawn_blocking_with, state_error};
use weaver_server_api_core::refusal_code::RefusalCode;

/// One-time codes at password sign-in.
#[derive(Debug, Clone, SimpleObject)]
pub struct OneTimeCodeStatus {
    /// When they were turned on, in milliseconds since 1970. Null while off.
    pub enabled_at: Option<f64>,
    /// Recovery codes not used yet.
    pub recovery_codes_left: u32,
}

/// What an authenticator app takes to make one-time codes. Shown once.
#[derive(Clone, SimpleObject)]
pub struct OneTimeCodeEnrolment {
    /// The `otpauth` address a QR code carries.
    pub authenticator_url: String,
    /// The same secret in base32, to type.
    pub secret: String,
}

pub(crate) async fn status(ctx: &Context<'_>) -> Result<OneTimeCodeStatus> {
    let on = run(ctx, |codes, db| codes.status(db)).await?;
    Ok(OneTimeCodeStatus {
        enabled_at: on.map(|on| on.since as f64 * 1000.0),
        recovery_codes_left: on.map_or(0, |on| on.recovery_codes_left),
    })
}

pub(crate) async fn start(ctx: &Context<'_>) -> Result<OneTimeCodeEnrolment> {
    let enrolment = run(ctx, |codes, db| codes.start(db)).await?;
    Ok(OneTimeCodeEnrolment {
        authenticator_url: enrolment.authenticator_url.expose().to_owned(),
        secret: enrolment.secret.expose().to_owned(),
    })
}

pub(crate) async fn confirm(ctx: &Context<'_>, code: String) -> Result<Vec<String>> {
    let codes = run(ctx, move |codes, db| codes.confirm(db, &code)).await?;
    tracing::info!("one-time codes turned on");
    Ok(shown(codes))
}

pub(crate) async fn regenerate_recovery_codes(ctx: &Context<'_>) -> Result<Vec<String>> {
    let codes = run(ctx, |codes, db| codes.regenerate_recovery_codes(db)).await?;
    tracing::info!("recovery codes made again");
    Ok(shown(codes))
}

pub(crate) async fn turn_off(ctx: &Context<'_>) -> Result<bool> {
    let deleted = run(ctx, |codes, db| codes.turn_off(db)).await?;
    if deleted {
        tracing::info!("one-time codes turned off");
    }
    Ok(deleted)
}

fn shown(codes: Vec<Secret>) -> Vec<String> {
    codes.iter().map(|code| code.expose().to_owned()).collect()
}

async fn run<T: Send + 'static>(
    ctx: &Context<'_>,
    work: impl FnOnce(&OneTimeCodes, &Database) -> Result<T, OneTimeCodeError> + Send + 'static,
) -> Result<T> {
    let codes = ctx.data::<OneTimeCodes>()?.clone();
    let db = ctx.data::<Database>()?.clone();
    spawn_blocking_with(move || work(&codes, &db), refusal).await
}

fn refusal(error: OneTimeCodeError) -> Error {
    match error {
        OneTimeCodeError::Refused(refusal) => {
            graphql_error(RefusalCode::OneTimeCodes(refusal.code()), refusal.message())
        }
        OneTimeCodeError::Storage(error) => state_error(error),
        OneTimeCodeError::Random | OneTimeCodeError::SecretUnreadable => {
            internal_error(error.to_string())
        }
    }
}
