// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The tables behind one-time codes: `one_time_code`, one row, and
// `one_time_recovery_codes`, at most one set.

use scryer_media_auth::Secret;
use scryer_media_auth::otp::{Algorithm, Profile, RecoveryCode};
use weaver_server_db::persistence::StateError;
use weaver_server_db::persistence::WriteLabel;
use weaver_server_db::persistence::connection::Database;
use weaver_server_db::persistence::encryption::{
    decrypt_value, encrypt_secret_for_write, is_encrypted,
};
use weaver_server_db::persistence::sql_runtime::{SqlArg, SqlRuntime, SqlTx};
use weaver_server_db::persistence::store_fault::ConflictFault;

use super::OneTimeCodesOn;
use crate::auth::service::hash_api_key;

pub(super) struct StoredCode {
    // `None` when the stored value does not open.
    pub(super) secret: Option<Secret>,
    // The secret as stored: names the enrolment a change is for.
    sealed: String,
    pub(super) profile: Profile,
    pub(super) confirmed: bool,
}

pub(super) fn read(db: &Database) -> Result<Option<StoredCode>, StateError> {
    let datastore = db.datastore();
    let key = db.encryption_key().cloned();
    db.run_sql_blocking_read(async move {
        let Some(row) = SqlRuntime::fetch_optional(
            datastore.read_exec(),
            "SELECT secret, algorithm, digits, period_seconds, confirmed_at
             FROM one_time_code WHERE id = 1",
            &[],
        )
        .await?
        else {
            return Ok(None);
        };
        let algorithm = Algorithm::from_stored_name(&row.text("algorithm")?);
        let digits = i32::try_from(row.i64("digits")?);
        let period = i32::try_from(row.i64("period_seconds")?);
        let profile = match (algorithm, digits, period) {
            (Ok(algorithm), Ok(digits), Ok(period)) => Profile::new(algorithm, digits, period).ok(),
            _ => None,
        }
        .ok_or_else(|| StateError::from(ConflictFault::OneTimeCodeSettings))?;
        let sealed = row.text("secret")?;
        let secret = if is_encrypted(&sealed) {
            key.as_ref()
                .and_then(|key| decrypt_value(key, &sealed).ok())
        } else {
            Some(sealed.clone())
        };
        Ok(Some(StoredCode {
            secret: secret.map(Secret::new),
            sealed,
            profile,
            confirmed: row.opt_i64("confirmed_at")?.is_some(),
        }))
    })
}

pub(super) fn status(db: &Database) -> Result<Option<OneTimeCodesOn>, StateError> {
    let datastore = db.datastore();
    db.run_sql_blocking_read(async move {
        SqlRuntime::fetch_optional(
            datastore.read_exec(),
            "SELECT confirmed_at,
                    (SELECT COUNT(*) FROM one_time_recovery_codes WHERE used_at IS NULL)
                        AS codes_left
             FROM one_time_code WHERE id = 1 AND confirmed_at IS NOT NULL",
            &[],
        )
        .await?
        .map(|row| {
            Ok(OneTimeCodesOn {
                since: row.i64("confirmed_at")?,
                recovery_codes_left: u32::try_from(row.i64("codes_left")?).unwrap_or(0),
            })
        })
        .transpose()
    })
}

// Stores a secret that waits for its code. False when one-time codes are on.
pub(super) fn put_pending(
    db: &Database,
    profile: &Profile,
    secret: &Secret,
) -> Result<bool, StateError> {
    let sealed = encrypt_secret_for_write(db.encryption_key(), &Some(secret.expose().to_string()))?
        .unwrap_or_default();
    let args = [
        SqlArg::Text(sealed),
        SqlArg::Text(profile.algorithm().stored_name().to_string()),
        SqlArg::I64(i64::from(profile.digits())),
        SqlArg::I64(i64::from(profile.period_seconds())),
    ];
    let datastore = db.datastore();
    db.run_sql_blocking(async move {
        SqlRuntime::execute(
            datastore.write_exec(),
            "INSERT INTO one_time_code (id, secret, algorithm, digits, period_seconds)
             VALUES (1, {}, {}, {}, {})
             ON CONFLICT(id) DO UPDATE SET secret = excluded.secret,
                 algorithm = excluded.algorithm, digits = excluded.digits,
                 period_seconds = excluded.period_seconds
             WHERE one_time_code.confirmed_at IS NULL",
            &args,
        )
        .await
        .map(|stored| stored > 0)
    })
}

// Turns `stored` on, `step` used up, with a fresh set of recovery codes.
// False when it is no longer the enrolment that waits.
pub(super) fn confirm(
    db: &Database,
    stored: &StoredCode,
    now: i64,
    step: i64,
    codes: &[RecoveryCode],
) -> Result<bool, StateError> {
    let args = [
        SqlArg::I64(now),
        SqlArg::I64(step),
        SqlArg::Text(stored.sealed.clone()),
    ];
    let hashes = hashes(codes);
    let datastore = db.datastore();
    db.run_sql_blocking(async move {
        SqlRuntime::run_in_transaction(&datastore, WriteLabel::ConfirmOneTimeCodes, |tx| {
            let (args, hashes) = (args.clone(), hashes.clone());
            Box::pin(async move {
                let confirmed = tx
                    .execute(
                        "UPDATE one_time_code SET confirmed_at = {}, last_step = {}
                         WHERE id = 1 AND confirmed_at IS NULL AND secret = {}",
                        &args,
                    )
                    .await?
                    > 0;
                if confirmed {
                    replace_in(tx, &hashes).await?;
                }
                Ok(confirmed)
            })
        })
        .await
    })
}

// False when one-time codes are off.
pub(super) fn replace_recovery_codes(
    db: &Database,
    codes: &[RecoveryCode],
) -> Result<bool, StateError> {
    let hashes = hashes(codes);
    let datastore = db.datastore();
    db.run_sql_blocking(async move {
        SqlRuntime::run_in_transaction(&datastore, WriteLabel::ReplaceRecoveryCodes, |tx| {
            let hashes = hashes.clone();
            Box::pin(async move {
                let on = tx
                    .fetch_optional(
                        "SELECT id FROM one_time_code WHERE id = 1 AND confirmed_at IS NOT NULL",
                        &[],
                    )
                    .await?
                    .is_some();
                if on {
                    replace_in(tx, &hashes).await?;
                }
                Ok(on)
            })
        })
        .await
    })
}

pub(super) fn turn_off(db: &Database) -> Result<bool, StateError> {
    let datastore = db.datastore();
    db.run_sql_blocking(async move {
        SqlRuntime::run_in_transaction(&datastore, WriteLabel::TurnOffOneTimeCodes, |tx| {
            Box::pin(delete_all(tx))
        })
        .await
    })
}

// Turns one-time codes off inside a larger change, a login reset included.
pub(in crate::auth) async fn delete_all(tx: &mut SqlTx<'_>) -> Result<bool, StateError> {
    tx.execute("DELETE FROM one_time_recovery_codes", &[])
        .await?;
    Ok(tx.execute("DELETE FROM one_time_code", &[]).await? > 0)
}

// Uses up the code of `step`. False when that step or a later one was used, or
// the secret has changed since it was read.
pub(super) fn use_step(db: &Database, stored: &StoredCode, step: i64) -> Result<bool, StateError> {
    let args = [
        SqlArg::I64(step),
        SqlArg::I64(step),
        SqlArg::Text(stored.sealed.clone()),
    ];
    let datastore = db.datastore();
    db.run_sql_blocking(async move {
        SqlRuntime::execute(
            datastore.write_exec(),
            "UPDATE one_time_code SET last_step = {}
             WHERE id = 1 AND confirmed_at IS NOT NULL
               AND (last_step IS NULL OR last_step < {}) AND secret = {}",
            &args,
        )
        .await
        .map(|used| used > 0)
    })
}

// False for a code that does not exist or was used.
pub(super) fn use_recovery_code(
    db: &Database,
    code: &RecoveryCode,
    now: i64,
) -> Result<bool, StateError> {
    let args = [
        SqlArg::I64(now),
        SqlArg::Bytes(hash_api_key(code.expose()).to_vec()),
    ];
    let datastore = db.datastore();
    db.run_sql_blocking(async move {
        SqlRuntime::execute(
            datastore.write_exec(),
            "UPDATE one_time_recovery_codes SET used_at = {}
             WHERE code_hash = {} AND used_at IS NULL",
            &args,
        )
        .await
        .map(|used| used > 0)
    })
}

fn hashes(codes: &[RecoveryCode]) -> Vec<Vec<u8>> {
    codes
        .iter()
        .map(|code| hash_api_key(code.expose()).to_vec())
        .collect()
}

async fn replace_in(tx: &mut SqlTx<'_>, hashes: &[Vec<u8>]) -> Result<(), StateError> {
    tx.execute("DELETE FROM one_time_recovery_codes", &[])
        .await?;
    let rows = vec!["({})"; hashes.len()].join(", ");
    let args: Vec<SqlArg> = hashes.iter().cloned().map(SqlArg::Bytes).collect();
    tx.execute(
        &format!("INSERT INTO one_time_recovery_codes (code_hash) VALUES {rows}"),
        &args,
    )
    .await?;
    Ok(())
}
