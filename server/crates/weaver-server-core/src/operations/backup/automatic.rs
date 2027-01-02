// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::faults::BackupFault;
use super::manifest::io_err;
use super::{BackupInfo, BackupService, BackupServiceError, BackupTrigger};
use crate::persistence::encryption::{decrypt_value, seal_value};
use crate::settings::persistence::SettingsPersistenceQueries;
use crate::settings::queries::SettingsQueries;
use jiff::civil::DateTime;
use jiff::{SignedDuration, Timestamp, ZonedDateTime};
use serde::Serialize;
use weaver_server_base::date_text::{Fraction, UtcMark, rfc3339};
use weaver_server_base::local_zone::first_instant;

pub(super) use weaver_server_composition::operations::backup::automatic::{
    AUTO_SETTINGS_KEY, StoredAutoSettings, decode_auto_settings,
};

#[derive(Clone, Debug, Serialize)]
pub struct AutoBackupSettings {
    pub enabled: bool,
    pub daily_time_local: String,
    pub auto_backup_key_present: bool,
    pub next_run_at: Option<String>,
}

pub struct AutoBackupSettingsInput {
    pub enabled: bool,
    pub daily_time_local: String,
    pub set_auto_backup_key: Option<String>,
    pub clear_auto_backup_key: bool,
}

pub fn compute_next_auto_backup_run_at(
    daily_time_local: &str,
    now: &ZonedDateTime,
) -> Result<ZonedDateTime, BackupServiceError> {
    compute_next_run(daily_time_local, now, |candidate| {
        first_instant(now.time_zone(), candidate)
    })
}

// `resolve` is the first moment a local time names, or none when the clocks
// skip it: the run then goes to the first whole minute after it that there is.
fn compute_next_run(
    daily_time_local: &str,
    now: &ZonedDateTime,
    resolve: impl Fn(DateTime) -> Option<Timestamp>,
) -> Result<ZonedDateTime, BackupServiceError> {
    let time = crate::bandwidth::schedule::parse_time(daily_time_local)
        .filter(|_| daily_time_local.len() == 5)
        .ok_or_else(|| BackupServiceError::Validation(BackupFault::DailyTimeInvalid))?;
    let today = now.date();
    for day in [Some(today), today.tomorrow().ok()].into_iter().flatten() {
        let candidate = day.to_datetime(time);
        for minute in 0..=180 {
            let at = candidate.saturating_add(SignedDuration::from_mins(minute));
            if let Some(value) = resolve(at) {
                if value >= now.timestamp() {
                    return Ok(value.to_zoned_datetime(now.time_zone().clone()));
                }
                break;
            }
        }
    }
    Err(BackupServiceError::Validation(BackupFault::NoNextRun))
}

// When a run is due, as the settings report it: UTC, with a numeric offset.
fn next_run_text(next: &ZonedDateTime) -> String {
    rfc3339(next.timestamp(), Fraction::Shortest, UtcMark::Numeric)
}

impl BackupService {
    pub(super) async fn stored_auto_settings(
        &self,
    ) -> Result<StoredAutoSettings, BackupServiceError> {
        let db = self.inner.db.clone();
        let value = tokio::task::spawn_blocking(move || db.get_setting(AUTO_SETTINGS_KEY))
            .await
            .map_err(io_err)?
            .map_err(io_err)?;
        Ok(value
            .map(|value| decode_auto_settings(&value))
            .unwrap_or_default())
    }

    pub async fn auto_backup_settings(&self) -> Result<AutoBackupSettings, BackupServiceError> {
        let settings = self.stored_auto_settings().await?;
        Ok(AutoBackupSettings {
            enabled: settings.enabled,
            daily_time_local: settings.daily_time_local,
            auto_backup_key_present: settings.encrypted_key.is_some(),
            next_run_at: self
                .inner
                .next_run
                .read()
                .unwrap_or_else(|error| error.into_inner())
                .clone(),
        })
    }

    pub async fn update_auto_backup_settings(
        &self,
        input: AutoBackupSettingsInput,
    ) -> Result<AutoBackupSettings, BackupServiceError> {
        let _guard = self.inner.settings_lock.lock().await;
        let next = compute_next_auto_backup_run_at(
            &input.daily_time_local,
            &weaver_server_base::e2e_clock::zoned_now(),
        )?;
        let mut settings = self.stored_auto_settings().await?;
        if input.clear_auto_backup_key && input.set_auto_backup_key.is_some() {
            return Err(BackupServiceError::Validation(
                BackupFault::AutomaticKeySetAndCleared,
            ));
        }
        if input.clear_auto_backup_key && input.enabled {
            return Err(BackupServiceError::Validation(
                BackupFault::AutomaticKeyInUse,
            ));
        }
        if let Some(key) = input.set_auto_backup_key {
            if key
                .chars()
                .filter(|character| !character.is_whitespace())
                .count()
                < 8
            {
                return Err(BackupServiceError::Validation(
                    BackupFault::AutomaticKeyTooShort,
                ));
            }
            let master_key = self
                .inner
                .db
                .encryption_key()
                .ok_or_else(|| BackupServiceError::Validation(BackupFault::NoMasterKey))?;
            settings.encrypted_key =
                Some(seal_value(master_key, &key).map_err(BackupServiceError::Seal)?);
        }
        if input.clear_auto_backup_key {
            settings.encrypted_key = None;
        }
        if input.enabled && settings.encrypted_key.is_none() {
            return Err(BackupServiceError::Validation(
                BackupFault::AutomaticKeyRequired,
            ));
        }
        settings.enabled = input.enabled;
        settings.daily_time_local = input.daily_time_local;
        let json = weaver_json::to_string(&settings).map_err(io_err)?;
        let db = self.inner.db.clone();
        tokio::task::spawn_blocking(move || db.set_setting(AUTO_SETTINGS_KEY, &json))
            .await
            .map_err(io_err)?
            .map_err(io_err)?;
        *self
            .inner
            .next_run
            .write()
            .unwrap_or_else(|error| error.into_inner()) =
            settings.enabled.then(|| next_run_text(&next));
        self.inner
            .settings_changed
            .send_modify(|generation| *generation = generation.wrapping_add(1));
        self.auto_backup_settings().await
    }

    pub async fn run_auto_backup(&self) -> Result<Option<BackupInfo>, BackupServiceError> {
        let settings = self.stored_auto_settings().await?;
        if !settings.enabled {
            return Ok(None);
        }
        let encrypted = settings
            .encrypted_key
            .ok_or(BackupServiceError::PasswordRequired)?;
        let key = self
            .inner
            .db
            .encryption_key()
            .ok_or_else(|| BackupServiceError::Validation(BackupFault::NoMasterKey))?;
        let password = decrypt_value(key, &encrypted).map_err(BackupServiceError::Seal)?;
        let (_, finished) = self
            .begin_backup(Some(password), BackupTrigger::Auto)
            .await?;
        finished.await.map_err(io_err)?.map(Some)
    }

    pub fn start_background_auto_backup_scheduler(&self) -> tokio::task::JoinHandle<()> {
        self.start_auto_backup_scheduler_with_clock(weaver_server_base::e2e_clock::zoned_now)
    }

    pub(super) fn start_auto_backup_scheduler_with_clock(
        &self,
        clock: impl Fn() -> ZonedDateTime + Send + Sync + 'static,
    ) -> tokio::task::JoinHandle<()> {
        let service = self.clone();
        let mut changes = self.inner.settings_changed.subscribe();
        tokio::spawn(async move {
            if let Err(error) = service.cleanup_stale_backup_files().await {
                tracing::warn!(%error, "could not clean abandoned backup files");
            }
            let mut last_run: Option<ZonedDateTime> = None;
            let mut runs = tokio::task::JoinSet::new();
            loop {
                changes.borrow_and_update();
                let settings = match service.stored_auto_settings().await {
                    Ok(settings) => settings,
                    Err(error) => {
                        tracing::warn!(%error, "could not read automatic backup settings");
                        if changes.changed().await.is_err() {
                            return;
                        }
                        continue;
                    }
                };
                if !settings.enabled {
                    *service
                        .inner
                        .next_run
                        .write()
                        .unwrap_or_else(|error| error.into_inner()) = None;
                    tokio::select! {
                        changed = changes.changed() => { if changed.is_err() { return; } }
                        _ = runs.join_next(), if !runs.is_empty() => {}
                    }
                    continue;
                }
                let now = clock();
                let after = match &last_run {
                    Some(last) => now
                        .clone()
                        .max(last.saturating_add(SignedDuration::from_secs(1))),
                    None => now.clone(),
                };
                let next = match compute_next_auto_backup_run_at(&settings.daily_time_local, &after)
                {
                    Ok(next) => next,
                    Err(error) => {
                        tracing::warn!(%error, "could not compute automatic backup time");
                        if changes.changed().await.is_err() {
                            return;
                        }
                        continue;
                    }
                };
                *service
                    .inner
                    .next_run
                    .write()
                    .unwrap_or_else(|error| error.into_inner()) = Some(next_run_text(&next));
                let delay = std::time::Duration::try_from(next.duration_since(&now))
                    .unwrap_or_default()
                    .min(weaver_server_base::e2e_clock::schedule_poll_interval());
                tokio::select! {
                    _ = tokio::time::sleep(delay) => {
                        if clock() < next { continue; }
                        last_run = Some(next.clone());
                        if runs.is_empty() {
                            let service = service.clone();
                            runs.spawn(async move { service.run_auto_backup().await });
                        } else {
                            let scheduled_at = next.strftime("%Y-%m-%d %H:%M:%S %:z");
                            tracing::warn!(%scheduled_at, "skipping automatic backup because a previous run is still active");
                        }
                    }
                    changed = changes.changed() => { if changed.is_err() { return; } }
                    result = runs.join_next(), if !runs.is_empty() => {
                        match result { Some(Ok(Err(error))) => tracing::warn!(%error, "automatic backup failed"), Some(Err(error)) => tracing::warn!(%error, "automatic backup task failed"), _ => {} }
                    }
                }
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::operations::recovery::credentials::StoredCredentialQueries;
    use crate::settings::persistence::SettingsPersistenceQueries;
    use crate::settings::queries::SettingsQueries;
    use jiff::ToSpan;
    use jiff::civil::date;
    use jiff::tz::TimeZone;

    #[test]
    fn malformed_schedule_fields_preserve_encryption_key_validation() {
        let db = crate::Database::open_in_memory().unwrap();
        let key = crate::persistence::encryption::EncryptionKey::generate();
        let ciphertext = seal_value(&key, "automatic password").unwrap();
        let json = weaver_json::json!({
            "enabled": "invalid",
            "daily_time_local": 300,
            "encrypted_key": ciphertext,
        })
        .to_string();
        db.set_setting(AUTO_SETTINGS_KEY, &json).unwrap();
        let recovered = decode_auto_settings(&json);
        assert!(!recovered.enabled);
        assert_eq!(recovered.daily_time_local, "03:00");
        assert_eq!(db.automatic_backup_ciphertext().unwrap(), Some(ciphertext));
        assert!(db.has_encrypted_credentials().unwrap());
        db.validate_encrypted_credentials(&key).unwrap();
        assert!(
            db.validate_encrypted_credentials(
                &crate::persistence::encryption::EncryptionKey::generate()
            )
            .is_err()
        );
        assert_eq!(db.get_setting(AUTO_SETTINGS_KEY).unwrap(), Some(json));
        for corrupt in ["{broken", "[]", r#"{"encrypted_key":42}"#] {
            db.set_setting(AUTO_SETTINGS_KEY, corrupt).unwrap();
            assert!(!decode_auto_settings(corrupt).enabled);
            assert!(!db.has_encrypted_credentials().unwrap());
            db.validate_encrypted_credentials(&key).unwrap();
            assert_eq!(
                db.get_setting(AUTO_SETTINGS_KEY).unwrap().as_deref(),
                Some(corrupt)
            );
        }
    }

    fn next_run(daily_time_local: &str, now: &ZonedDateTime) -> ZonedDateTime {
        compute_next_auto_backup_run_at(daily_time_local, now).unwrap()
    }

    #[test]
    fn daily_time_uses_today_at_exact_time_otherwise_next_day() {
        let now = date(2026, 1, 2)
            .at(3, 0, 0, 0)
            .to_zoned_datetime(TimeZone::UTC)
            .unwrap();
        assert_eq!(next_run("03:00", &now), now);
        assert_eq!(next_run("03:00", &(&now + 1.second())), &now + 1.day());
        assert_eq!(next_run("04:00", &now), &now + 1.hour());
        for invalid in ["3:00", "24:00", "12:60", "bogus"] {
            assert!(compute_next_auto_backup_run_at(invalid, &now).is_err());
        }
    }

    #[test]
    fn daily_time_walks_dst_gap_and_uses_earlier_ambiguous_instant() {
        let new_york = TimeZone::get("America/New_York").unwrap();
        let midnight = |day: jiff::civil::Date| day.to_zoned_datetime(new_york.clone()).unwrap();
        let spring = date(2026, 3, 8);
        let next = next_run("02:30", &midnight(spring));
        assert_eq!(next.datetime(), spring.at(3, 0, 0, 0));
        let fall = date(2026, 11, 1);
        let next = next_run("01:30", &midnight(fall));
        assert_eq!(next.datetime(), fall.at(1, 30, 0, 0));
        assert_eq!(next.offset(), jiff::tz::offset(-4));
        assert!(compute_next_run("01:30", &midnight(fall), |_| None).is_err());
    }

    // The text the settings report, whole seconds or not.
    #[test]
    fn the_next_run_is_reported_in_utc_with_a_numeric_offset() {
        let local = |nanos| {
            Timestamp::new(1_767_323_045, nanos)
                .unwrap()
                .to_zoned_datetime(TimeZone::get("America/Denver").unwrap())
        };
        assert_eq!(next_run_text(&local(0)), "2026-01-02T03:04:05+00:00");
        assert_eq!(
            next_run_text(&local(120_000_000)),
            "2026-01-02T03:04:05.120+00:00"
        );
    }
}
