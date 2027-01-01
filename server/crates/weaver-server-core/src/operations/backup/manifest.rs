// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::faults::{
    BackupFault, BackupIoFault, BackupSource, RestoreBlocked, RestoreKeyRefused, RestoreWarning,
};
use crate::operations::backup::OperationsBackupQueries;
use std::collections::BTreeMap;
use std::path::PathBuf;

use serde::{Deserialize, Serialize};
use weaver_server_base::closed_words::closed_words;

use super::catalog::{BackupTableClassification, catalog_tables};
use super::logical::{LogicalBackupExport, TablePartMetadata};
use crate::Database;
use crate::jobs::stored_word::{ClosedWord, StoredWord, closed_word};
use crate::persistence::encryption::KeySource;
use crate::persistence::sql_runtime::SqlEngine;
use crate::settings::Config;

pub(crate) const LEGACY_BACKUP_FORMAT_VERSION: u32 = 1;
pub(crate) const BACKUP_FORMAT_VERSION: &str = BundleFormat::V2.as_str();

closed_words! {
    // The bundle formats with a name.
    BundleFormat {
        V2 => "weaver-backup-bundle-v2",
    }
}

closed_words! {
    // What a backup holds.
    BackupScope {
        // The database, and nothing of the queue's work on disk.
        StableState => "stable_state",
    }
}

closed_word!(BundleFormat);
closed_word!(BackupScope);

// Where a bundle's key came from, as its secrets record it. Nothing decides
// on it: it is there for whoever opens the bundle.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct RecordedKeySource(pub(crate) KeySource);

impl ClosedWord for RecordedKeySource {
    fn word(self) -> &'static str {
        self.0.as_str()
    }

    fn of_word(word: &str) -> Option<Self> {
        KeySource::parse(word).map(Self)
    }
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum BackupFormatVersion {
    Legacy(u32),
    Named(StoredWord<BundleFormat>),
}

impl BackupFormatVersion {
    pub fn is_legacy(&self) -> bool {
        matches!(self, Self::Legacy(LEGACY_BACKUP_FORMAT_VERSION))
    }

    pub fn is_bundle_v2(&self) -> bool {
        match self {
            Self::Legacy(_) => false,
            Self::Named(format) => match format.known() {
                Some(BundleFormat::V2) => true,
                None => false,
            },
        }
    }
}

impl std::fmt::Display for BackupFormatVersion {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Legacy(version) => version.fmt(formatter),
            Self::Named(version) => version.as_str().fmt(formatter),
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct BackupSourcePaths {
    pub data_dir: String,
    pub intermediate_dir: String,
    pub complete_dir: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BackupManifest {
    pub format_version: BackupFormatVersion,
    pub scope: StoredWord<BackupScope>,
    pub created_at_epoch_ms: u64,
    pub weaver_schema_version: i64,
    #[serde(default)]
    pub source_weaver_version: String,
    #[serde(default)]
    pub source_engine: StoredWord<SqlEngine>,
    #[serde(default)]
    pub included_tables: Vec<String>,
    #[serde(default)]
    pub tables: BTreeMap<String, TablePartMetadata>,
    #[serde(default)]
    pub part_checksums: BTreeMap<String, String>,
    pub source_paths: BackupSourcePaths,
    pub encrypted: bool,
    // Extension packages a pre-0.9 bundle carried, parsed only so a restore can
    // say how many it ignored.
    //
    // Post-processing scripts are files in the scripts directory with no
    // digest and no managed install location, so there is nothing left to
    // restore these into. Never written: new bundles omit the field entirely,
    // and an older Weaver reading one defaults it back to empty.
    #[serde(default, rename = "managed_packages", skip_serializing)]
    pub legacy_managed_packages: Vec<weaver_json::Value>,
    #[serde(default)]
    pub notes: Vec<String>,
}

impl BackupManifest {
    // The warning a restore surfaces when the bundle carried extension
    // packages, or `None` when it did not.
    pub(crate) fn legacy_package_warning(&self) -> Option<RestoreWarning> {
        let count = self.legacy_managed_packages.len();
        (count > 0).then_some(RestoreWarning::PackagesNotRestored(count))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct BackupInstanceSecrets {
    pub encryption_master_key: String,
    pub key_source: StoredWord<RecordedKeySource>,
}

#[derive(Debug, Clone, Serialize)]
pub struct BackupStatus {
    pub can_restore: bool,
    pub busy: bool,
    pub reason: Option<RestoreBlocked>,
    pub pending_restore: Option<String>,
    pub pending_restore_error: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct CategoryRemapRequirement {
    pub category_name: String,
    pub current_dest_dir: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct BackupInspectResult {
    pub manifest: BackupManifest,
    pub required_category_remaps: Vec<CategoryRemapRequirement>,
    pub key_compatible: bool,
    pub warnings: Vec<RestoreWarning>,
}

#[derive(Debug, Clone, Serialize)]
pub struct RestoreReport {
    pub restored: bool,
    pub staged: bool,
    pub restart_required: bool,
    pub pending_restore_id: Option<String>,
    pub history_jobs: u64,
    pub category_remaps_applied: usize,
    pub warnings: Vec<RestoreWarning>,
}

#[derive(Debug)]
pub struct BackupArtifact {
    pub filename: String,
    pub path: PathBuf,
    pub(super) temporary_directory: Option<tempfile::TempDir>,
}

impl BackupArtifact {
    pub fn into_parts(self) -> (String, PathBuf, Option<tempfile::TempDir>) {
        (self.filename, self.path, self.temporary_directory)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CategoryRemapInput {
    pub category_name: String,
    pub new_dest_dir: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RestoreOptions {
    pub data_dir: String,
    pub intermediate_dir: Option<String>,
    pub complete_dir: Option<String>,
    pub category_remaps: Vec<CategoryRemapInput>,
}

#[derive(Debug, Clone, thiserror::Error)]
pub enum BackupServiceError {
    #[error("backup or restore already in progress")]
    Busy,
    #[error("restore target is not pristine")]
    NotPristine,
    #[error("backup password is required for this archive")]
    PasswordRequired,
    #[error("backup password is invalid")]
    InvalidPassword,
    #[error("unsupported backup format version {0}")]
    UnsupportedFormat(String),
    #[error("backup scope '{0}' is not supported")]
    UnsupportedScope(String),
    #[error(
        "backup schema version {backup} is not compatible with runtime schema version {runtime}"
    )]
    SchemaMismatch { backup: i64, runtime: i64 },
    #[error("restore requires category remaps for: {0}")]
    MissingCategoryRemaps(String),
    #[error("restore encryption key is incompatible: {0}")]
    KeyIncompatible(RestoreKeyRefused),
    #[error("validation failed: {0}")]
    Validation(BackupFault),
    // The kept automatic backup password, which was not sealed or opened.
    #[error("validation failed: {0}")]
    Seal(crate::persistence::encryption::SealFault),
    #[error("I/O error: {0}")]
    Io(BackupIoFault),
}

impl BackupServiceError {
    // The settings the archive holds do not stand.
    pub(super) fn config_refused(faults: Vec<crate::settings::faults::ConfigFault>) -> Self {
        Self::Validation(BackupFault::Config(faults.into()))
    }

    // What the backup or the restore's options hold does not read or write as
    // it has to.
    pub(super) fn unusable(error: impl Into<BackupSource>) -> Self {
        Self::Validation(BackupFault::Unusable(error.into()))
    }
}

pub(crate) fn build_bundle_manifest(
    source_paths: BackupSourcePaths,
    export: &LogicalBackupExport,
    instance_secrets_checksum: String,
) -> BackupManifest {
    let mut part_checksums = export
        .tables
        .iter()
        .map(|(table, metadata)| (format!("tables/{table}.ndjson"), metadata.checksum.clone()))
        .collect::<BTreeMap<_, _>>();
    part_checksums.insert("instance-secrets.json".into(), instance_secrets_checksum);
    BackupManifest {
        format_version: BackupFormatVersion::Named(BundleFormat::V2.into()),
        scope: BackupScope::StableState.into(),
        created_at_epoch_ms: epoch_ms_now(),
        weaver_schema_version: export.schema_version,
        source_weaver_version: env!("CARGO_PKG_VERSION").to_string(),
        source_engine: export.source_engine.into(),
        included_tables: export.tables.keys().cloned().collect(),
        tables: export.tables.clone(),
        part_checksums,
        source_paths,
        encrypted: true,
        legacy_managed_packages: Vec::new(),
        notes: vec![
            "Logical stable-state bundle; active work and media payloads are excluded.".into(),
            "The encrypted bundle contains the source instance encryption master key.".into(),
        ],
    }
}

pub(crate) fn validate_manifest(
    db: &Database,
    manifest: &BackupManifest,
) -> Result<(), BackupServiceError> {
    validate_manifest_structure(manifest)?;
    let runtime_schema = db.schema_version().map_err(io_err)?;
    if manifest.weaver_schema_version > runtime_schema {
        return Err(BackupServiceError::SchemaMismatch {
            backup: manifest.weaver_schema_version,
            runtime: runtime_schema,
        });
    }
    Ok(())
}

pub(crate) fn validate_manifest_structure(
    manifest: &BackupManifest,
) -> Result<(), BackupServiceError> {
    if !manifest.format_version.is_legacy() && !manifest.format_version.is_bundle_v2() {
        return Err(BackupServiceError::UnsupportedFormat(
            manifest.format_version.to_string(),
        ));
    }
    match manifest.scope.known() {
        Some(BackupScope::StableState) => {}
        None => {
            return Err(BackupServiceError::UnsupportedScope(
                manifest.scope.as_str().to_string(),
            ));
        }
    }
    // The legacy format never carried packages, and its unpacker refuses every
    // entry outside manifest.json and backup.db, so a declaration here means
    // the manifest and the archive disagree.
    if manifest.format_version.is_legacy() && !manifest.legacy_managed_packages.is_empty() {
        return Err(BackupServiceError::Validation(
            BackupFault::LegacyDeclaresPackages,
        ));
    }
    if manifest.format_version.is_bundle_v2() {
        let export_tables = catalog_tables(&[BackupTableClassification::Export]);
        if manifest.tables.keys().any(|table| {
            table.is_empty()
                || !table
                    .bytes()
                    .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
                || !export_tables.contains(table)
        }) {
            return Err(BackupServiceError::Validation(
                BackupFault::TableUnsupported,
            ));
        }
        let expected_checksums = manifest
            .tables
            .iter()
            .map(|(table, metadata)| (format!("tables/{table}.ndjson"), metadata.checksum.clone()))
            .chain(std::iter::once((
                "instance-secrets.json".to_string(),
                manifest
                    .part_checksums
                    .get("instance-secrets.json")
                    .cloned()
                    .unwrap_or_default(),
            )))
            .collect::<BTreeMap<_, _>>();
        if !manifest.encrypted
            || manifest.tables.is_empty()
            || manifest.source_engine.known().is_none()
            || manifest.source_paths.data_dir.trim().is_empty()
            || manifest.source_paths.intermediate_dir.trim().is_empty()
            || manifest.source_paths.complete_dir.trim().is_empty()
            || manifest.included_tables != manifest.tables.keys().cloned().collect::<Vec<_>>()
            || manifest.part_checksums != expected_checksums
        {
            return Err(BackupServiceError::Validation(
                BackupFault::ManifestIncomplete,
            ));
        }
    }
    Ok(())
}

pub(crate) fn required_category_remaps(config: &Config) -> Vec<CategoryRemapRequirement> {
    let old_complete_dir = config.complete_dir();
    let mut out = Vec::new();
    for category in &config.categories {
        let Some(dest_dir) = &category.dest_dir else {
            continue;
        };
        if !super::restore::stored_path_has_prefix(dest_dir, &old_complete_dir) {
            out.push(CategoryRemapRequirement {
                category_name: category.name.clone(),
                current_dest_dir: dest_dir.clone(),
            });
        }
    }
    out.sort_by(|a, b| a.category_name.cmp(&b.category_name));
    out
}

pub(crate) fn epoch_ms_now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

pub(crate) fn io_err(error: impl Into<BackupSource>) -> BackupServiceError {
    BackupServiceError::Io(BackupIoFault::Source(error.into()))
}

#[cfg(test)]
mod tests {
    use super::*;

    // Other releases read a bundle, so what its manifest is written as is pinned.
    #[test]
    fn a_manifest_is_written_byte_for_byte() {
        let manifest = BackupManifest {
            format_version: BackupFormatVersion::Named(BundleFormat::V2.into()),
            scope: BackupScope::StableState.into(),
            created_at_epoch_ms: 1_800_000_000_123,
            weaver_schema_version: 196,
            source_weaver_version: "0.18.2".into(),
            source_engine: SqlEngine::Sqlite.into(),
            included_tables: vec!["jobs".into(), "feeds".into()],
            tables: BTreeMap::new(),
            part_checksums: BTreeMap::from([("instance-secrets.json".into(), "ab".into())]),
            source_paths: BackupSourcePaths {
                data_dir: "C:\\data \"one\"".into(),
                intermediate_dir: "/data/café".into(),
                complete_dir: "/data/\u{1}".into(),
            },
            encrypted: true,
            legacy_managed_packages: Vec::new(),
            notes: Vec::new(),
        };
        let written = weaver_json::to_string_pretty(&manifest).unwrap();
        assert_eq!(
            written,
            format!(
                r#"{{
  "format_version": "{BACKUP_FORMAT_VERSION}",
  "scope": "stable_state",
  "created_at_epoch_ms": 1800000000123,
  "weaver_schema_version": 196,
  "source_weaver_version": "0.18.2",
  "source_engine": "sqlite",
  "included_tables": [
    "jobs",
    "feeds"
  ],
  "tables": {{}},
  "part_checksums": {{
    "instance-secrets.json": "ab"
  }},
  "source_paths": {{
    "data_dir": "C:\\data \"one\"",
    "intermediate_dir": "/data/café",
    "complete_dir": "/data/\u0001"
  }},
  "encrypted": true,
  "notes": []
}}"#
            )
        );
    }

    // A restore names a history of more than 4G jobs whole.
    #[test]
    fn a_restore_report_counts_history_past_u32() {
        let report = RestoreReport {
            restored: false,
            staged: true,
            restart_required: true,
            pending_restore_id: None,
            history_jobs: (1 << 32) + 7,
            category_remaps_applied: 0,
            warnings: Vec::new(),
        };
        let json = weaver_json::to_value(&report).unwrap();
        assert_eq!(json["history_jobs"], weaver_json::json!(4_294_967_303_u64));
    }
}
