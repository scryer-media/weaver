// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use crate::settings::service::SettingsServiceQueries;
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Component, Path, PathBuf};

use sqlx::sqlite::{SqliteConnectOptions, SqliteConnection};
use sqlx::{Connection, Row, Sqlite, Transaction};

use super::logical::{
    append_table_objects, read_table_objects, rewrite_table_objects, visit_table_objects,
};
use super::manifest::{BackupManifest, BackupServiceError, RestoreOptions};
use crate::Database;
use crate::settings::Config;
use crate::settings::folders::{FolderRefused, take_folder_here};
use weaver_server_disk::store::{Disk, Location};

struct BackupDbRewrite {
    backup_db_path: PathBuf,
    data_dir: String,
    intermediate_dir: Option<String>,
    complete_dir: Option<String>,
    category_updates: Vec<(u32, String)>,
    path_remaps: Vec<PathRemap>,
}

#[derive(Clone, Debug)]
struct PathRemap {
    source: String,
    target: Location,
}

struct ResolvedRestorePaths {
    // On this machine, where the other two need not be.
    data: PathBuf,
    intermediate: Location,
    complete: Location,
}

fn resolve_restore_paths(
    options: &RestoreOptions,
) -> Result<ResolvedRestorePaths, BackupServiceError> {
    take_folder_here(options.data_dir.trim(), None).map_err(unusable)?;
    let data = absolute_restore_path("data_dir", &options.data_dir)?;
    let intermediate = match normalized_optional_path(&options.intermediate_dir) {
        Some(path) => restore_job_folder("intermediate_dir", &path)?,
        None => Location::local(data.join("intermediate")),
    };
    let complete = match normalized_optional_path(&options.complete_dir) {
        Some(path) => restore_job_folder("complete_dir", &path)?,
        None => Location::local(data.join("complete")),
    };
    Ok(ResolvedRestorePaths {
        data,
        intermediate,
        complete,
    })
}

pub(crate) fn normalize_restore_options(
    mut options: RestoreOptions,
) -> Result<RestoreOptions, BackupServiceError> {
    let resolved = resolve_restore_paths(&options)?;
    let category_remaps = category_remap_map(&options)?;
    options.data_dir = resolved.data.display().to_string();
    options.intermediate_dir = normalized_optional_path(&options.intermediate_dir)
        .map(|_| resolved.intermediate.to_string());
    options.complete_dir =
        normalized_optional_path(&options.complete_dir).map(|_| resolved.complete.to_string());
    for remap in &mut options.category_remaps {
        let name = remap.category_name.trim().to_string();
        remap.new_dest_dir = category_remaps
            .get(&name)
            .expect("validated category remap")
            .to_string();
        remap.category_name = name;
    }
    Ok(options)
}

fn unusable(refused: FolderRefused) -> BackupServiceError {
    BackupServiceError::Validation(refused.to_string())
}

// A folder jobs work in or are delivered to, which may be on a share. Whether
// the share answers is not asked: the restore is of what was saved.
fn restore_job_folder(label: &str, value: &str) -> Result<Location, BackupServiceError> {
    let at = Location::parse(value.trim())
        .map_err(|why| BackupServiceError::Validation(format!("{label}: {why}")))?;
    match at.share_key() {
        Some(_) => Ok(at),
        None => absolute_restore_path(label, value).map(Location::local),
    }
}

fn absolute_restore_path(label: &str, value: &str) -> Result<PathBuf, BackupServiceError> {
    let value = value.trim();
    let path = PathBuf::from(value);
    if path.is_empty() || !path.is_absolute() {
        return Err(BackupServiceError::Validation(format!(
            "{label} must be an absolute path"
        )));
    }
    if value.contains('\0')
        || path
            .components()
            .any(|component| matches!(component, Component::ParentDir))
    {
        return Err(BackupServiceError::Validation(format!(
            "{label} contains an unsafe path component"
        )));
    }
    Ok(path
        .components()
        .filter(|component| *component != Component::CurDir)
        .collect())
}

fn normalized_optional_path(value: &Option<String>) -> Option<String> {
    value
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
}

fn category_remap_map(
    options: &RestoreOptions,
) -> Result<BTreeMap<String, Location>, BackupServiceError> {
    let mut remaps = BTreeMap::new();
    for remap in &options.category_remaps {
        let category = remap.category_name.trim();
        if category.is_empty() {
            return Err(BackupServiceError::Validation(
                "category remap name must not be empty".into(),
            ));
        }
        let destination = restore_job_folder("category remap destination", &remap.new_dest_dir)?;
        if remaps.insert(category.to_string(), destination).is_some() {
            return Err(BackupServiceError::Validation(format!(
                "category {category} is remapped more than once"
            )));
        }
    }
    Ok(remaps)
}

fn validate_used_category_remaps(
    remaps: &BTreeMap<String, Location>,
    used: &BTreeSet<String>,
) -> Result<(), BackupServiceError> {
    let unused = remaps
        .keys()
        .filter(|category| !used.contains(*category))
        .cloned()
        .collect::<Vec<_>>();
    if unused.is_empty() {
        Ok(())
    } else {
        Err(BackupServiceError::Validation(format!(
            "category remaps do not match required source categories: {}",
            unused.join(", ")
        )))
    }
}

fn normalize_path_remaps(remaps: &mut Vec<PathRemap>) -> Result<(), BackupServiceError> {
    let mut unique = BTreeMap::<String, PathRemap>::new();
    for remap in remaps.drain(..) {
        if remap.source.trim().is_empty() {
            continue;
        }
        let key = stored_path_match_key(&remap.source);
        if let Some(existing) = unique.get(&key) {
            if existing.target != remap.target {
                return Err(BackupServiceError::Validation(format!(
                    "source path {} has conflicting restore destinations",
                    remap.source
                )));
            }
            continue;
        }
        unique.insert(key, remap);
    }
    *remaps = unique.into_values().collect();
    remaps.sort_by(|left, right| {
        stored_path_match_key(&right.source)
            .len()
            .cmp(&stored_path_match_key(&left.source).len())
    });
    Ok(())
}

fn stored_path_match_key(value: &str) -> String {
    let windows = is_windows_stored_path(value);
    let normalized = normalize_stored_path(value, windows);
    if windows {
        normalized.to_ascii_lowercase()
    } else {
        normalized
    }
}

fn is_windows_stored_path(value: &str) -> bool {
    let bytes = value.as_bytes();
    (bytes.len() >= 3
        && bytes[0].is_ascii_alphabetic()
        && bytes[1] == b':'
        && matches!(bytes[2], b'/' | b'\\'))
        || value.starts_with(r"\\")
}

fn normalize_stored_path(value: &str, windows: bool) -> String {
    let mut normalized = if windows {
        value.trim().replace('\\', "/")
    } else {
        value.trim().to_string()
    };
    while normalized.len() > 1 && normalized.ends_with('/') {
        normalized.pop();
    }
    normalized
}

fn rewrite_stored_prefix(path: &str, source: &str, target: &Location) -> Option<Location> {
    let windows = is_windows_stored_path(source);
    let path = normalize_stored_path(path, windows);
    let source = normalize_stored_path(source, windows);
    if source.is_empty() || path.len() < source.len() || !path.is_char_boundary(source.len()) {
        return None;
    }
    let prefix = &path[..source.len()];
    let prefix_matches = if windows {
        prefix.eq_ignore_ascii_case(&source)
    } else {
        prefix == source
    };
    if !prefix_matches {
        return None;
    }
    let remainder = if source == "/" {
        path.trim_prefix('/')
    } else if path.len() == source.len() {
        ""
    } else if path.as_bytes().get(source.len()) == Some(&b'/') {
        &path[source.len() + 1..]
    } else {
        return None;
    };
    let mut rewritten = target.clone();
    for component in remainder
        .split('/')
        .filter(|component| !component.is_empty())
    {
        match component {
            "." => {}
            ".." => return None,
            component => rewritten = rewritten.join(component),
        }
    }
    Some(rewritten)
}

pub(super) fn stored_path_has_prefix(path: &str, source: &str) -> bool {
    rewrite_stored_prefix(path, source, &Location::local("")).is_some()
}

pub(crate) fn rewrite_backup_db_for_restore(
    backup_db_path: &Path,
    source_config: &Config,
    options: &RestoreOptions,
) -> Result<(), BackupServiceError> {
    let resolved = resolve_restore_paths(options)?;
    let remap_map = category_remap_map(options)?;
    let old_data = source_config.data_dir.clone();
    let old_intermediate = source_config.intermediate_dir();
    let old_complete = source_config.complete_dir();
    let mut path_remaps = vec![
        PathRemap {
            source: old_intermediate,
            target: resolved.intermediate.clone(),
        },
        PathRemap {
            source: old_complete.clone(),
            target: resolved.complete.clone(),
        },
        PathRemap {
            source: old_data,
            target: Location::local(resolved.data.clone()),
        },
    ];

    let mut missing = Vec::new();
    let mut used_remaps = BTreeSet::new();
    let mut category_updates = Vec::new();
    for category in &source_config.categories {
        let Some(dest_dir) = &category.dest_dir else {
            continue;
        };
        let new_dest = if let Some(rewritten) =
            rewrite_stored_prefix(dest_dir, &old_complete, &resolved.complete)
        {
            rewritten
        } else if let Some(mapped) = remap_map.get(category.name.trim()) {
            used_remaps.insert(category.name.trim().to_string());
            mapped.clone()
        } else {
            missing.push(category.name.clone());
            continue;
        };

        path_remaps.push(PathRemap {
            source: dest_dir.clone(),
            target: new_dest.clone(),
        });
        category_updates.push((category.id, new_dest.to_string()));
    }

    if !missing.is_empty() {
        missing.sort();
        return Err(BackupServiceError::MissingCategoryRemaps(
            missing.join(", "),
        ));
    }
    validate_used_category_remaps(&remap_map, &used_remaps)?;
    normalize_path_remaps(&mut path_remaps)?;

    rewrite_backup_db_artifact_blocking(BackupDbRewrite {
        backup_db_path: backup_db_path.to_path_buf(),
        data_dir: resolved.data.display().to_string(),
        intermediate_dir: normalized_optional_path(&options.intermediate_dir),
        complete_dir: normalized_optional_path(&options.complete_dir),
        category_updates,
        path_remaps,
    })?;

    let backup_db = Database::open(backup_db_path)
        .map_err(|e| BackupServiceError::Validation(e.to_string()))?;
    let rewritten = backup_db
        .load_config()
        .map_err(|e| BackupServiceError::Validation(e.to_string()))?;
    backup_db
        .checkpoint_sqlite()
        .map_err(|error| BackupServiceError::Validation(error.to_string()))?;
    backup_db
        .close()
        .map_err(|error| BackupServiceError::Validation(error.to_string()))?;
    rewritten
        .validate()
        .map_err(|errors| BackupServiceError::Validation(errors.join("; ")))?;

    Ok(())
}

fn rewrite_backup_db_artifact_blocking(rewrite: BackupDbRewrite) -> Result<(), BackupServiceError> {
    let handle = std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|e| BackupServiceError::Validation(e.to_string()))?;
        runtime.block_on(rewrite_backup_db_artifact(rewrite))
    });
    handle.join().map_err(|_| {
        BackupServiceError::Validation("backup rewrite worker thread panicked".to_string())
    })?
}

#[expect(
    clippy::disallowed_methods,
    reason = "writer gate: writes a backup file on its own connection, never the live database"
)]
async fn rewrite_backup_db_artifact(rewrite: BackupDbRewrite) -> Result<(), BackupServiceError> {
    let BackupDbRewrite {
        backup_db_path,
        data_dir,
        intermediate_dir,
        complete_dir,
        category_updates,
        path_remaps,
    } = rewrite;
    let options = SqliteConnectOptions::new()
        .filename(&backup_db_path)
        .create_if_missing(false)
        .foreign_keys(true)
        .busy_timeout(std::time::Duration::from_millis(5_000));
    let mut conn = SqliteConnection::connect_with(&options)
        .await
        .map_err(|e| BackupServiceError::Validation(e.to_string()))?;
    let mut tx = conn
        .begin()
        .await
        .map_err(|e| BackupServiceError::Validation(e.to_string()))?;

    set_or_insert_setting(&mut tx, "data_dir", &data_dir).await?;

    let history = sqlx::query("SELECT job_id, output_dir, nzb_path FROM job_history")
        .fetch_all(&mut *tx)
        .await
        .map_err(|error| BackupServiceError::Validation(error.to_string()))?;
    for row in history {
        let job_id: i64 = row
            .try_get("job_id")
            .map_err(|error| BackupServiceError::Validation(error.to_string()))?;
        let output_dir = row
            .try_get::<Option<String>, _>("output_dir")
            .map_err(|error| BackupServiceError::Validation(error.to_string()))?
            .map(|path| rewrite_path_with_roots(&path, &path_remaps));
        let nzb_path = row
            .try_get::<Option<String>, _>("nzb_path")
            .map_err(|error| BackupServiceError::Validation(error.to_string()))?
            .map(|path| rewrite_path_with_roots(&path, &path_remaps));
        sqlx::query("UPDATE job_history SET output_dir = ?, nzb_path = ? WHERE job_id = ?")
            .bind(output_dir)
            .bind(nzb_path)
            .bind(job_id)
            .execute(&mut *tx)
            .await
            .map_err(|error| BackupServiceError::Validation(error.to_string()))?;
    }

    rewrite_legacy_machine_paths(&mut tx, &path_remaps).await?;

    match &intermediate_dir {
        Some(value) if !value.trim().is_empty() => {
            set_or_insert_setting(&mut tx, "intermediate_dir", value.trim()).await?
        }
        _ => {
            sqlx::query("DELETE FROM settings WHERE key = ?")
                .bind("intermediate_dir")
                .execute(&mut *tx)
                .await
                .map_err(|e| BackupServiceError::Validation(e.to_string()))?;
        }
    }

    match &complete_dir {
        Some(value) if !value.trim().is_empty() => {
            set_or_insert_setting(&mut tx, "complete_dir", value.trim()).await?
        }
        _ => {
            sqlx::query("DELETE FROM settings WHERE key = ?")
                .bind("complete_dir")
                .execute(&mut *tx)
                .await
                .map_err(|e| BackupServiceError::Validation(e.to_string()))?;
        }
    }

    for (category_id, new_dest) in category_updates {
        let updated = sqlx::query("UPDATE categories SET dest_dir = ? WHERE id = ?")
            .bind(new_dest)
            .bind(i64::from(category_id))
            .execute(&mut *tx)
            .await
            .map_err(|e| BackupServiceError::Validation(e.to_string()))?;
        if updated.rows_affected() == 0 {
            return Err(BackupServiceError::Validation(format!(
                "category id {category_id} not found in backup"
            )));
        }
    }

    tx.commit()
        .await
        .map_err(|e| BackupServiceError::Validation(e.to_string()))
}

async fn rewrite_legacy_machine_paths(
    tx: &mut Transaction<'_, Sqlite>,
    roots: &[PathRemap],
) -> Result<(), BackupServiceError> {
    let settings = sqlx::query("SELECT key, value FROM settings WHERE key = 'watch_folder.path'")
        .fetch_all(&mut **tx)
        .await
        .map_err(|error| BackupServiceError::Validation(error.to_string()))?;
    let mut disable_watch_folder = false;
    for row in settings {
        let key: String = row
            .try_get("key")
            .map_err(|error| BackupServiceError::Validation(error.to_string()))?;
        let value: String = row
            .try_get("value")
            .map_err(|error| BackupServiceError::Validation(error.to_string()))?;
        let rewritten = {
            let mapped = rewrite_watched_folder(&value, roots);
            disable_watch_folder = mapped.is_none();
            mapped.unwrap_or_default()
        };
        set_or_insert_setting(tx, &key, &rewritten).await?;
    }
    if disable_watch_folder {
        set_or_insert_setting(tx, "watch_folder.mode", "off").await?;
    }

    Ok(())
}

fn rewrite_path_with_roots(path: &str, roots: &[PathRemap]) -> String {
    rewrite_first_matching_prefix(path, roots)
        .map_or_else(|| path.to_string(), |path| path.to_string())
}

#[expect(
    clippy::disallowed_methods,
    reason = "writer gate: writes a backup file on its own connection, never the live database"
)]
async fn set_or_insert_setting(
    conn: &mut Transaction<'_, Sqlite>,
    key: &str,
    value: &str,
) -> Result<(), BackupServiceError> {
    let updated = sqlx::query("UPDATE settings SET value = ? WHERE key = ?")
        .bind(value)
        .bind(key)
        .execute(&mut **conn)
        .await
        .map_err(|e| BackupServiceError::Validation(e.to_string()))?;
    if updated.rows_affected() == 0 {
        sqlx::query("INSERT INTO settings (key, value) VALUES (?, ?)")
            .bind(key)
            .bind(value)
            .execute(&mut **conn)
            .await
            .map_err(|e| BackupServiceError::Validation(e.to_string()))?;
    }
    Ok(())
}

pub(crate) fn rewrite_logical_bundle_for_restore(
    root: &Path,
    manifest: &mut BackupManifest,
    options: &RestoreOptions,
) -> Result<(), BackupServiceError> {
    let resolved = resolve_restore_paths(options)?;
    let remaps = category_remap_map(options)?;
    let old_data = manifest.source_paths.data_dir.clone();
    let old_intermediate = manifest.source_paths.intermediate_dir.clone();
    let old_complete = manifest.source_paths.complete_dir.clone();
    let mut path_remaps = vec![
        PathRemap {
            source: old_intermediate,
            target: resolved.intermediate.clone(),
        },
        PathRemap {
            source: old_complete.clone(),
            target: resolved.complete.clone(),
        },
        PathRemap {
            source: old_data,
            target: Location::local(resolved.data.clone()),
        },
    ];
    let mut category_destinations = BTreeMap::new();
    let mut missing = Vec::new();
    let mut used_remaps = BTreeSet::new();
    visit_table_objects(root, "categories", |row| {
        let Some(name) = row.get("name").and_then(serde_json::Value::as_str) else {
            return Ok(());
        };
        let Some(destination) = row.get("dest_dir").and_then(serde_json::Value::as_str) else {
            return Ok(());
        };
        let target = if let Some(rewritten) =
            rewrite_stored_prefix(destination, &old_complete, &resolved.complete)
        {
            rewritten
        } else if let Some(mapped) = remaps.get(name.trim()) {
            used_remaps.insert(name.trim().to_string());
            mapped.clone()
        } else {
            missing.push(name.to_string());
            return Ok(());
        };
        path_remaps.push(PathRemap {
            source: destination.to_string(),
            target: target.clone(),
        });
        category_destinations.insert(name.to_string(), target);
        Ok(())
    })
    .map_err(|error| BackupServiceError::Validation(error.to_string()))?;
    if !missing.is_empty() {
        missing.sort();
        missing.dedup();
        return Err(BackupServiceError::MissingCategoryRemaps(
            missing.join(", "),
        ));
    }
    validate_used_category_remaps(&remaps, &used_remaps)?;
    normalize_path_remaps(&mut path_remaps)?;

    let source_settings = read_table_objects(root, "settings")
        .map_err(|error| BackupServiceError::Validation(error.to_string()))?;
    let source_setting_keys = source_settings
        .iter()
        .filter_map(|row| row.get("key").and_then(serde_json::Value::as_str))
        .collect::<std::collections::BTreeSet<_>>();
    let source_watch_path = source_settings.iter().find_map(|row| {
        (row.get("key").and_then(serde_json::Value::as_str) == Some("watch_folder.path"))
            .then(|| row.get("value").and_then(serde_json::Value::as_str))
            .flatten()
    });
    let restored_watch_path =
        source_watch_path.and_then(|path| rewrite_watched_folder(path, &path_remaps));
    let disable_watch_folder = source_watch_path.is_some() && restored_watch_path.is_none();
    rewrite_manifest_table(root, manifest, "settings", |row| {
        let Some(key) = row.get("key").and_then(serde_json::Value::as_str) else {
            return Ok(());
        };
        let replacement = match key {
            "data_dir" => resolved.data.display().to_string(),
            "intermediate_dir" => resolved.intermediate.to_string(),
            "complete_dir" => resolved.complete.to_string(),
            "watch_folder.path" => restored_watch_path.clone().unwrap_or_default(),
            "watch_folder.mode" if disable_watch_folder => "off".into(),
            _ => return Ok(()),
        };
        row.insert("value".into(), serde_json::Value::String(replacement));
        Ok(())
    })?;
    let settings_metadata = manifest.tables.get("settings").ok_or_else(|| {
        BackupServiceError::Validation("logical backup has no settings table".into())
    })?;
    if !settings_metadata
        .columns
        .iter()
        .any(|column| column == "key")
        || !settings_metadata
            .columns
            .iter()
            .any(|column| column == "value")
    {
        return Err(BackupServiceError::Validation(
            "logical backup settings table is missing key/value columns".into(),
        ));
    }
    let setting_template = source_settings.first().cloned().unwrap_or_else(|| {
        settings_metadata
            .columns
            .iter()
            .map(|column| (column.clone(), serde_json::Value::Null))
            .collect()
    });
    let missing_settings = [
        ("data_dir", resolved.data.display().to_string()),
        ("intermediate_dir", resolved.intermediate.to_string()),
        ("complete_dir", resolved.complete.to_string()),
    ]
    .into_iter()
    .filter(|(key, _)| !source_setting_keys.contains(key))
    .map(|(key, value)| {
        let mut row = setting_template.clone();
        row.insert("key".into(), serde_json::Value::String(key.into()));
        row.insert("value".into(), serde_json::Value::String(value));
        row
    })
    .collect::<Vec<_>>();
    append_manifest_table_rows(root, manifest, "settings", &missing_settings)?;
    rewrite_manifest_table(root, manifest, "categories", |row| {
        let name = row
            .get("name")
            .and_then(serde_json::Value::as_str)
            .unwrap_or_default();
        if row.get("dest_dir").is_none_or(serde_json::Value::is_null) {
            return Ok(());
        }
        let rewritten = category_destinations.get(name).ok_or_else(|| {
            crate::StateError::Database(format!(
                "category {name} has no resolved restore destination"
            ))
        })?;
        row.insert(
            "dest_dir".into(),
            serde_json::Value::String(rewritten.to_string()),
        );
        Ok(())
    })?;
    rewrite_manifest_table(root, manifest, "job_history", |row| {
        for column in ["output_dir", "nzb_path"] {
            rewrite_path_value(row, column, &path_remaps);
        }
        Ok(())
    })?;

    manifest.source_paths.data_dir = resolved.data.display().to_string();
    manifest.source_paths.intermediate_dir = resolved.intermediate.to_string();
    manifest.source_paths.complete_dir = resolved.complete.to_string();
    let bytes = weaver_json::to_vec_pretty(manifest)
        .map_err(|error| BackupServiceError::Validation(error.to_string()))?;
    Disk::local()
        .write_blocking(&Location::local(root.join("manifest.json")), &bytes)
        .map_err(super::manifest::io_err)?;
    Ok(())
}

fn rewrite_manifest_table<F>(
    root: &Path,
    manifest: &mut BackupManifest,
    table: &str,
    rewrite: F,
) -> Result<(), BackupServiceError>
where
    F: FnMut(&mut serde_json::Map<String, serde_json::Value>) -> Result<(), crate::StateError>,
{
    let Some(source_metadata) = manifest.tables.get(table) else {
        return Ok(());
    };
    let source_columns = source_metadata.columns.clone();
    let mut metadata = rewrite_table_objects(root, table, rewrite)
        .map_err(|error| BackupServiceError::Validation(error.to_string()))?;
    let rewritten_columns = metadata
        .columns
        .iter()
        .collect::<std::collections::BTreeSet<_>>();
    let expected_columns = source_columns
        .iter()
        .collect::<std::collections::BTreeSet<_>>();
    if metadata.rows != 0 && rewritten_columns != expected_columns {
        return Err(BackupServiceError::Validation(format!(
            "rewriting backup table {table} changed its source columns"
        )));
    }
    metadata.columns = source_columns;
    manifest
        .part_checksums
        .insert(format!("tables/{table}.ndjson"), metadata.checksum.clone());
    manifest.tables.insert(table.to_string(), metadata);
    Ok(())
}

fn append_manifest_table_rows(
    root: &Path,
    manifest: &mut BackupManifest,
    table: &str,
    rows: &[serde_json::Map<String, serde_json::Value>],
) -> Result<(), BackupServiceError> {
    let metadata = manifest
        .tables
        .get(table)
        .ok_or_else(|| BackupServiceError::Validation(format!("backup has no {table} table")))?;
    let metadata = append_table_objects(root, table, rows, metadata)
        .map_err(|error| BackupServiceError::Validation(error.to_string()))?;
    manifest
        .part_checksums
        .insert(format!("tables/{table}.ndjson"), metadata.checksum.clone());
    manifest.tables.insert(table.to_string(), metadata);
    Ok(())
}

fn rewrite_path_value(
    row: &mut serde_json::Map<String, serde_json::Value>,
    column: &str,
    roots: &[PathRemap],
) {
    let Some(path) = row.get(column).and_then(serde_json::Value::as_str) else {
        return;
    };
    let Some(rewritten) = rewrite_first_matching_prefix(path, roots) else {
        return;
    };
    row.insert(
        column.into(),
        serde_json::Value::String(rewritten.to_string()),
    );
}

// The watched folder where it goes, and none when that is on a share, which
// is not watched.
fn rewrite_watched_folder(path: &str, roots: &[PathRemap]) -> Option<String> {
    rewrite_first_matching_prefix(path, roots)
        .filter(|at| at.share_key().is_none())
        .map(|at| at.to_string())
}

fn rewrite_first_matching_prefix(path: &str, roots: &[PathRemap]) -> Option<Location> {
    roots
        .iter()
        .find_map(|remap| rewrite_stored_prefix(path, &remap.source, &remap.target))
}

#[cfg(test)]
use weaver_server_composition::operations::backup::job_info_from_history;

#[cfg(test)]
mod tests {
    use super::{
        PathRemap, job_info_from_history, rewrite_path_with_roots, stored_path_has_prefix,
    };
    use std::path::PathBuf;
    use weaver_server_disk::store::Location;

    #[test]
    fn path_rewrite_prefers_specific_complete_and_intermediate_roots() {
        let new_data = PathBuf::from("/new");
        let new_complete = PathBuf::from("/library");
        let new_intermediate = PathBuf::from("/scratch");
        let roots = [
            PathRemap {
                source: "/old/intermediate".into(),
                target: Location::local(new_intermediate.clone()),
            },
            PathRemap {
                source: "/old/complete".into(),
                target: Location::local(new_complete.clone()),
            },
            PathRemap {
                source: "/old".into(),
                target: Location::local(new_data),
            },
        ];

        // Rewritten paths are rebuilt one component at a time under the new
        // root, so the expected values use the host's own separator.
        assert_eq!(
            rewrite_path_with_roots("/old/complete/movie/file.mkv", &roots),
            new_complete
                .join("movie")
                .join("file.mkv")
                .display()
                .to_string()
        );
        assert_eq!(
            rewrite_path_with_roots("/old/intermediate/job/file.part", &roots),
            new_intermediate
                .join("job")
                .join("file.part")
                .display()
                .to_string()
        );
        assert_eq!(
            rewrite_path_with_roots("/old/complete-ish/file", &roots),
            PathBuf::from("/new")
                .join("complete-ish")
                .join("file")
                .display()
                .to_string()
        );
    }

    #[test]
    fn path_rewrite_handles_foreign_windows_paths() {
        let roots = [PathRemap {
            source: r"C:\Weaver\Data\Complete".into(),
            target: Location::local("/library"),
        }];

        assert_eq!(
            rewrite_path_with_roots(r"c:\weaver\data\complete\Movie\Feature.mkv", &roots),
            PathBuf::from("/library")
                .join("Movie")
                .join("Feature.mkv")
                .display()
                .to_string()
        );
        assert!(stored_path_has_prefix(
            r"C:\Weaver\Data\Complete\Movie",
            r"c:\weaver\data\complete"
        ));
        assert!(!stored_path_has_prefix(
            r"C:\Weaver\Data\Complete-ish\Movie",
            r"C:\Weaver\Data\Complete"
        ));
    }

    #[cfg(unix)]
    #[test]
    fn restore_targets_reject_parent_traversal() {
        use super::absolute_restore_path;

        assert!(absolute_restore_path("data_dir", "/safe/../escape").is_err());
        assert_eq!(
            absolute_restore_path("data_dir", "/safe/./target").unwrap(),
            PathBuf::from("/safe/target")
        );
    }

    // The job folders may be restored onto a share, and what is stored below
    // them goes with them. The data folder may not, and a watched folder that
    // would land there is not watched.
    #[cfg(unix)]
    #[test]
    fn a_restore_onto_a_share_takes_the_job_folders_there() {
        use super::{BackupServiceError, RestoreOptions, resolve_restore_paths};

        let options = |data: &str, complete: &str| RestoreOptions {
            data_dir: data.into(),
            intermediate_dir: None,
            complete_dir: Some(complete.into()),
            category_remaps: Vec::new(),
        };
        let resolved = resolve_restore_paths(&options("/data", "/smb/nas/Media/done")).unwrap();
        assert_eq!(resolved.data, PathBuf::from("/data"));
        assert_eq!(resolved.intermediate.to_string(), "/data/intermediate");
        assert_eq!(resolved.complete.to_string(), "/smb/nas/Media/done");
        for refused in [
            options("/smb/nas/Media/data", "/library"),
            options("/data", "/smb/nas"),
            options("/data", "library"),
        ] {
            assert!(matches!(
                resolve_restore_paths(&refused),
                Err(BackupServiceError::Validation(_))
            ));
        }

        let roots = [
            PathRemap {
                source: "/old/complete".into(),
                target: resolved.complete,
            },
            PathRemap {
                source: "/old".into(),
                target: Location::local(resolved.data),
            },
        ];
        assert_eq!(
            rewrite_path_with_roots("/old/complete/movie/file.mkv", &roots),
            "/smb/nas/Media/done/movie/file.mkv"
        );
        assert_eq!(
            super::rewrite_watched_folder("/old/complete/watch", &roots),
            None
        );
        assert_eq!(
            super::rewrite_watched_folder("/old/watch", &roots).as_deref(),
            Some("/data/watch")
        );
    }

    #[test]
    fn history_snapshot_preserves_repairing_and_moving_status_shapes() {
        let repairing = job_info_from_history(crate::JobHistoryRow {
            output_share: None,
            failure: None,
            protocol: crate::jobs::Protocol::Nzb,
            job_id: 1,
            job_hash: None,
            name: "repairing".into(),
            status: "repairing".into(),
            error_message: None,
            total_bytes: 1,
            downloaded_bytes: 1,
            optional_recovery_bytes: 0,
            optional_recovery_downloaded_bytes: 0,
            failed_bytes: 0,
            health: 1000,
            category: None,
            output_dir: None,
            nzb_path: None,
            created_at: 1,
            completed_at: 2,
            metadata: Default::default(),
            server_attribution: None,
            archived_at: None,
        });
        assert_eq!(repairing.status, crate::JobStatus::Repairing);
        assert_eq!(repairing.download_state, crate::DownloadState::Complete);
        assert_eq!(repairing.post_state, crate::PostState::Repairing);

        let moving = job_info_from_history(crate::JobHistoryRow {
            output_share: None,
            failure: None,
            protocol: crate::jobs::Protocol::Nzb,
            job_id: 2,
            job_hash: None,
            name: "moving".into(),
            status: "moving".into(),
            error_message: None,
            total_bytes: 1,
            downloaded_bytes: 1,
            optional_recovery_bytes: 0,
            optional_recovery_downloaded_bytes: 0,
            failed_bytes: 0,
            health: 1000,
            category: None,
            output_dir: None,
            nzb_path: None,
            created_at: 1,
            completed_at: 2,
            metadata: Default::default(),
            server_attribution: None,
            archived_at: None,
        });
        assert_eq!(moving.status, crate::JobStatus::Moving);
        assert_eq!(moving.download_state, crate::DownloadState::Complete);
        assert_eq!(moving.post_state, crate::PostState::Finalizing);
    }
}
