// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use weaver_server_api_core::refusal_code::RefusalCode;
use weaver_server_api_types::system::types::DatabaseEngineGql;
use weaver_server_core::date_text::{Fraction, UtcMark, rfc3339};
use weaver_server_core::operations::BackupServiceError;

// The one place a backup failure gets its code.
fn backup_refusal(error: &BackupServiceError) -> RefusalCode {
    match error {
        BackupServiceError::Busy | BackupServiceError::NotPristine => RefusalCode::Conflict,
        BackupServiceError::PasswordRequired
        | BackupServiceError::InvalidPassword
        | BackupServiceError::UnsupportedFormat(_)
        | BackupServiceError::UnsupportedScope(_)
        | BackupServiceError::SchemaMismatch { .. }
        | BackupServiceError::MissingCategoryRemaps(_)
        | BackupServiceError::KeyIncompatible(_)
        | BackupServiceError::Validation(_)
        | BackupServiceError::Seal(_) => RefusalCode::InvalidInput,
        BackupServiceError::Io(_) => RefusalCode::Internal,
    }
}

// The /api status of a backup failure.
pub fn backup_error_status_code(error: &BackupServiceError) -> axum::http::StatusCode {
    match error {
        BackupServiceError::Busy | BackupServiceError::NotPristine => {
            axum::http::StatusCode::CONFLICT
        }
        BackupServiceError::PasswordRequired
        | BackupServiceError::InvalidPassword
        | BackupServiceError::UnsupportedFormat(_)
        | BackupServiceError::UnsupportedScope(_)
        | BackupServiceError::SchemaMismatch { .. }
        | BackupServiceError::MissingCategoryRemaps(_)
        | BackupServiceError::KeyIncompatible(_)
        | BackupServiceError::Validation(_)
        | BackupServiceError::Seal(_) => axum::http::StatusCode::BAD_REQUEST,
        BackupServiceError::Io(_) => axum::http::StatusCode::INTERNAL_SERVER_ERROR,
    }
}

// The GraphQL code of a backup failure: the same kinds the /api status names.
pub(crate) fn backup_error(error: BackupServiceError) -> graphql_turbo::Error {
    let code = backup_refusal(&error);
    weaver_server_api_core::auth::graphql_error(code, error.to_string())
}

#[derive(graphql_turbo::SimpleObject)]
#[graphql(name = "BackupInfo")]
pub struct BackupInfoGql {
    pub filename: String,
    pub size_bytes: u64,
    #[graphql(deprecation = "Use createdTime.")]
    pub created_at: String,
    /// When the backup was made.
    pub created_time: jiff::Timestamp,
    pub format_version: String,
    pub source_weaver_version: String,
    /// Null when the bundle names no engine this version knows.
    pub source_engine: Option<DatabaseEngineGql>,
    pub encrypted: bool,
    pub row_counts: graphql_turbo::Json<std::collections::BTreeMap<String, u64>>,
    pub trigger: BackupTriggerGql,
    pub status: BackupArtifactStatusGql,
    pub error: Option<String>,
}

#[derive(graphql_turbo::Enum, Clone, Copy, PartialEq, Eq)]
#[graphql(name = "BackupTrigger")]
pub enum BackupTriggerGql {
    Manual,
    Auto,
}
#[derive(graphql_turbo::Enum, Clone, Copy, PartialEq, Eq)]
#[graphql(name = "BackupArtifactStatus")]
pub enum BackupArtifactStatusGql {
    Creating,
    Ready,
    Failed,
}

fn created_at_text(created_at: jiff::Timestamp) -> String {
    rfc3339(created_at, Fraction::Shortest, UtcMark::Numeric)
}

impl From<weaver_server_core::operations::backup::BackupInfo> for BackupInfoGql {
    fn from(info: weaver_server_core::operations::backup::BackupInfo) -> Self {
        use weaver_server_core::operations::backup::{BackupArtifactStatus, BackupTrigger};
        Self {
            filename: info.filename,
            size_bytes: info.size_bytes,
            created_at: created_at_text(info.created_at),
            created_time: info.created_at,
            format_version: info.format_version,
            source_weaver_version: info.source_weaver_version,
            source_engine: info.source_engine.known().map(Into::into),
            encrypted: info.encrypted,
            row_counts: graphql_turbo::Json(info.row_counts),
            error: info.error,
            trigger: match info.trigger {
                BackupTrigger::Manual => BackupTriggerGql::Manual,
                BackupTrigger::Auto => BackupTriggerGql::Auto,
            },
            status: match info.status {
                BackupArtifactStatus::Creating => BackupArtifactStatusGql::Creating,
                BackupArtifactStatus::Ready => BackupArtifactStatusGql::Ready,
                BackupArtifactStatus::Failed => BackupArtifactStatusGql::Failed,
            },
        }
    }
}

#[derive(graphql_turbo::SimpleObject)]
#[graphql(name = "BackupSettings")]
pub struct BackupSettingsGql {
    pub custom_backup_path: Option<String>,
    pub backup_path: String,
}
impl From<weaver_server_core::operations::backup::BackupSettings> for BackupSettingsGql {
    fn from(value: weaver_server_core::operations::backup::BackupSettings) -> Self {
        Self {
            custom_backup_path: value.custom_backup_path,
            backup_path: value.backup_path,
        }
    }
}
#[derive(graphql_turbo::SimpleObject)]
#[graphql(name = "AutoBackupSettings")]
pub struct AutoBackupSettingsGql {
    pub enabled: bool,
    pub daily_time_local: String,
    pub auto_backup_key_present: bool,
    pub next_run_at: Option<String>,
}
impl From<weaver_server_core::operations::backup::AutoBackupSettings> for AutoBackupSettingsGql {
    fn from(value: weaver_server_core::operations::backup::AutoBackupSettings) -> Self {
        Self {
            enabled: value.enabled,
            daily_time_local: value.daily_time_local,
            auto_backup_key_present: value.auto_backup_key_present,
            next_run_at: value.next_run_at,
        }
    }
}
#[derive(graphql_turbo::InputObject)]
#[graphql(name = "AutoBackupSettingsInput")]
pub struct AutoBackupSettingsInputGql {
    pub enabled: bool,
    pub daily_time_local: String,
    pub set_auto_backup_key: Option<String>,
    #[graphql(default)]
    pub clear_auto_backup_key: bool,
}

#[cfg(test)]
mod tests {
    use super::*;
    use weaver_server_core::operations::backup::{BackupFault, BackupIoFault};

    #[test]
    fn a_backup_time_is_written_with_a_numeric_utc_offset() {
        for (nanos, expected) in [
            (0, "2026-01-02T03:04:05+00:00"),
            (678_000_000, "2026-01-02T03:04:05.678+00:00"),
            (678_901_000, "2026-01-02T03:04:05.678901+00:00"),
            (678_901_234, "2026-01-02T03:04:05.678901234+00:00"),
        ] {
            let at = jiff::Timestamp::new(1_767_323_045, nanos).unwrap();
            assert_eq!(created_at_text(at), expected);
        }
    }

    #[test]
    fn a_backup_gives_its_time_as_an_instant_and_as_its_released_text() {
        use weaver_server_core::jobs::stored_word::StoredWord;
        use weaver_server_core::operations::backup::{
            BackupArtifactStatus, BackupInfo, BackupTrigger,
        };
        use weaver_server_core::persistence::sql_runtime::SqlEngine;
        let at = jiff::Timestamp::new(1_767_323_045, 678_000_000).unwrap();
        let shown = BackupInfoGql::from(BackupInfo {
            filename: "weaver.backup".into(),
            size_bytes: 1,
            created_at: at,
            format_version: "1".into(),
            source_weaver_version: "0.19.0".into(),
            source_engine: StoredWord::Known(SqlEngine::Sqlite),
            encrypted: false,
            row_counts: Default::default(),
            trigger: BackupTrigger::Manual,
            status: BackupArtifactStatus::Ready,
            error: None,
        });
        assert_eq!(shown.created_time, at);
        assert_eq!(shown.created_at, "2026-01-02T03:04:05.678+00:00");
    }

    // The GraphQL code follows the /api status of each kind; the sentence
    // is unchanged.
    #[test]
    fn each_backup_failure_carries_the_code_of_its_kind() {
        let cases = [
            (BackupServiceError::Busy, "CONFLICT"),
            (BackupServiceError::NotPristine, "CONFLICT"),
            (BackupServiceError::InvalidPassword, "INVALID_INPUT"),
            (
                BackupServiceError::Validation(BackupFault::ArchiveTooLarge),
                "INVALID_INPUT",
            ),
            (BackupServiceError::Io(BackupIoFault::TimedOut), "INTERNAL"),
        ];
        for (error, code) in cases {
            let message = error.to_string();
            let refused = backup_error(error);
            assert_eq!(refused.message, message);
            assert_eq!(
                refused.extensions().get("code"),
                Some(&graphql_turbo::Value::from(code))
            );
        }
    }
}
