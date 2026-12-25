// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use crate::operations::backup::OperationsBackupLogicalInternalQueries;
use crate::operations::backup::OperationsBackupQueries;
use crate::operations::recovery::credentials::StoredCredentialQueries;
use crate::settings::service::SettingsServiceQueries;
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use super::logical::verify_table_parts;
use super::manifest::{
    BackupInstanceSecrets, BackupManifest, BackupServiceError, RestoreOptions, io_err,
    validate_manifest,
};
use super::permissions;
use crate::Database;
use crate::persistence::encryption::promote_restore_encryption_key;
use crate::persistence::sql_runtime::{SqlArg, SqlRuntime};
use weaver_server_disk::store::{self, Cause, Disk, EntryKind, Location, OpenMode};

pub(crate) const PENDING_RESTORE_DIR: &str = "restore-pending";
const READY_MARKER: &str = "restore-ready";
const LOCATION_POINTER: &str = "restore-pending-location";
const PENDING_METADATA: &str = "pending.json";
const PROMOTION_JOURNAL: &str = "promotion.json";
const FAILURE_REPORT: &str = "restore-error.json";
const DATABASE_RESTORE_MARKER_KEY: &str = "backup_restore_generation";

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct PendingRestoreMetadata {
    pub restore_id: String,
    pub legacy: bool,
    pub current_data_dir: String,
    pub restore_locator_dir: String,
    #[serde(default)]
    pub legacy_key_fingerprint: Option<String>,
    #[serde(default)]
    pub legacy_backup_checksum: Option<String>,
    pub options: RestoreOptions,
}

#[derive(Clone, Debug)]
pub struct PendingRestoreOutcome {
    pub restore_id: String,
}

#[derive(Clone, Debug)]
pub(crate) struct PendingRestoreStatus {
    pub restore_id: String,
    pub error: Option<String>,
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum PromotionPhase {
    Validated,
    DatabasePrepared,
    DatabaseInstalled,
    KeyPromoted,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct PromotionJournal {
    restore_id: String,
    phase: PromotionPhase,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct RestoreFailure {
    restore_id: String,
    error: String,
}

#[cfg(test)]
thread_local! {
    static RESTORE_FAIL_AFTER_PHASE: std::cell::Cell<Option<PromotionPhase>> =
        const { std::cell::Cell::new(None) };
    static RESTORE_FAIL_DATABASE_IMPORT: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}

#[cfg(test)]
pub(crate) fn set_restore_test_fail_after(phase: Option<PromotionPhase>) {
    RESTORE_FAIL_AFTER_PHASE.set(phase);
}

#[cfg(test)]
pub(crate) fn set_restore_test_fail_database_import(fail: bool) {
    RESTORE_FAIL_DATABASE_IMPORT.set(fail);
}

#[cfg(test)]
fn fail_after_phase_if_requested(phase: PromotionPhase) -> Result<(), BackupServiceError> {
    if RESTORE_FAIL_AFTER_PHASE.get() == Some(phase) {
        RESTORE_FAIL_AFTER_PHASE.set(None);
        Err(BackupServiceError::Io(format!(
            "injected restore interruption after {phase:?}"
        )))
    } else {
        Ok(())
    }
}

#[cfg(not(test))]
fn fail_after_phase_if_requested(_phase: PromotionPhase) -> Result<(), BackupServiceError> {
    Ok(())
}

#[cfg(test)]
fn fail_database_import_if_requested() -> Result<(), BackupServiceError> {
    if RESTORE_FAIL_DATABASE_IMPORT.replace(false) {
        Err(BackupServiceError::Io(
            "injected restore database import failure".into(),
        ))
    } else {
        Ok(())
    }
}

#[cfg(not(test))]
fn fail_database_import_if_requested() -> Result<(), BackupServiceError> {
    Ok(())
}

pub(crate) fn pending_restore_path(data_dir: &Path) -> PathBuf {
    let direct = data_dir.join(PENDING_RESTORE_DIR);
    if is_file(&direct.join(READY_MARKER)) {
        return direct;
    }
    read_text(&data_dir.join(LOCATION_POINTER))
        .ok()
        .map(|path| PathBuf::from(path.trim()))
        .filter(|path| {
            path.is_absolute()
                && path
                    .file_name()
                    .is_some_and(|name| name == PENDING_RESTORE_DIR)
                && is_file(&path.join(READY_MARKER))
        })
        .unwrap_or(direct)
}

pub(crate) fn pending_restore_status(data_dir: &Path) -> Option<PendingRestoreStatus> {
    let root = pending_restore_path(data_dir);
    if !is_file(&root.join(READY_MARKER)) {
        return None;
    }
    let restore_id = read(&root.join(PENDING_METADATA))
        .ok()
        .and_then(|bytes| weaver_json::from_slice::<PendingRestoreMetadata>(&bytes).ok())
        .map(|metadata| metadata.restore_id)?;
    let error = read(&root.join(FAILURE_REPORT))
        .ok()
        .and_then(|bytes| weaver_json::from_slice::<RestoreFailure>(&bytes).ok())
        .map(|failure| failure.error);
    Some(PendingRestoreStatus { restore_id, error })
}

pub(crate) fn stage_pending_restore(
    extracted_root: &Path,
    current_data_dir: &Path,
    metadata: &PendingRestoreMetadata,
) -> Result<(), BackupServiceError> {
    let destination = current_data_dir.join(PENDING_RESTORE_DIR);
    if is_taken(&destination) || is_taken(&current_data_dir.join(LOCATION_POINTER)) {
        return Err(BackupServiceError::Validation(
            "a restore is already pending; restart Weaver before staging another".into(),
        ));
    }
    create_dir_all_durable(current_data_dir)?;
    let pointer_destination = canonical(current_data_dir)
        .map_err(io_err)?
        .join(PENDING_RESTORE_DIR);
    let staging = current_data_dir.join(format!(".restore-pending-{}", metadata.restore_id));
    if is_taken(&staging) {
        return Err(BackupServiceError::Validation(
            "a restore staging reservation already exists; restart Weaver before retrying".into(),
        ));
    }
    let reservation = (|| {
        create_folder(&staging).map_err(io_err)?;
        set_directory_owner_only(&staging)?;
        write_owner_only_json(&staging.join(PENDING_METADATA), metadata)?;
        sync_directory(&staging)
    })();
    if let Err(error) = reservation {
        let _ = remove_tree(&staging);
        return Err(error);
    }

    let mut pointer_dirs = Vec::new();
    for pointer_dir in [
        PathBuf::from(&metadata.restore_locator_dir),
        PathBuf::from(&metadata.options.data_dir),
    ] {
        if pointer_dir != current_data_dir && !pointer_dirs.contains(&pointer_dir) {
            pointer_dirs.push(pointer_dir);
        }
    }
    let mut written_pointers: Vec<PathBuf> = Vec::new();
    for pointer_dir in pointer_dirs {
        if let Err(error) = write_location_pointer(&pointer_dir, &pointer_destination) {
            for written in written_pointers {
                let _ = remove_file(&written);
            }
            let _ = remove_tree(&staging);
            return Err(error);
        }
        written_pointers.push(pointer_dir.join(LOCATION_POINTER));
    }

    let mut published = false;
    let result = (|| {
        copy_tree(extracted_root, &staging)?;
        let ready = staging.join(READY_MARKER);
        write_owner_only(&ready, metadata.restore_id.as_bytes())?;
        sync_directory(&staging)?;
        rename(&staging, &destination).map_err(io_err)?;
        published = true;
        sync_directory(current_data_dir)
    })();
    if let Err(error) = result {
        for written in written_pointers {
            let _ = remove_file(&written);
        }
        let _ = remove_tree(&staging);
        if published {
            let _ = remove_tree(&destination);
        }
        let _ = sync_directory(current_data_dir);
        return Err(error);
    }
    Ok(())
}

pub fn apply_pending_restore(
    db: Database,
    data_dir: &Path,
) -> Result<(Database, Option<PendingRestoreOutcome>), BackupServiceError> {
    cleanup_completed_restores(data_dir)?;
    let root = pending_restore_path(data_dir);
    let mut live_db = Some(db);
    let result = apply_pending_restore_inner(&mut live_db, data_dir, &root);
    if let Err(error) = &result {
        if let Some(db) = live_db.take() {
            // A failed promotion hands nothing back to the caller, so close the
            // handle deterministically instead of leaving its connections to
            // shut down in the background: Windows refuses to replace or delete
            // the database files while any of them are still open, which would
            // make the next attempt fail on a sharing violation.
            let _ = db.close();
        }
        if read_promotion_journal(&root)
            .ok()
            .flatten()
            .is_none_or(|journal| journal.phase <= PromotionPhase::Validated)
        {
            // Nothing to undo outside the pending directory itself.
        }
        if let Ok(metadata) = read_pending_metadata(&root) {
            let _ = write_atomic_owner_only_json(
                &root.join(FAILURE_REPORT),
                &RestoreFailure {
                    restore_id: metadata.restore_id,
                    error: error.to_string(),
                },
            );
        }
    }
    result
}

fn cleanup_completed_restores(data_dir: &Path) -> Result<(), BackupServiceError> {
    let mut parents = BTreeSet::from([data_dir.to_path_buf()]);
    let pointer = data_dir.join(LOCATION_POINTER);
    if let Ok(raw) = read_text(&pointer) {
        let pending = PathBuf::from(raw.trim());
        if pending.is_absolute()
            && pending
                .file_name()
                .is_some_and(|name| name == PENDING_RESTORE_DIR)
            && let Some(parent) = pending.parent()
        {
            parents.insert(parent.to_path_buf());
            if !exists(&pending) {
                remove_file_if_present(&pointer)?;
                sync_directory(data_dir)?;
            }
        }
    }
    for parent in parents {
        let entries = match Disk::local().list_blocking(&Location::local(&parent)) {
            Ok(entries) => entries,
            Err(error) if error.cause() == Cause::NotFound => continue,
            Err(error) => return Err(io_err(error)),
        };
        for entry in entries {
            let entry = entry.map_err(io_err)?;
            let name = entry.name();
            if name.to_str().is_some_and(|name| {
                name.starts_with(".restore-completed-") || name.starts_with(".restore-pending-")
            }) {
                let path = parent.join(&name);
                cleanup_restore_location_pointers(&path)?;
                remove_tree(&path).map_err(io_err)?;
            }
        }
        sync_directory(&parent)?;
    }
    Ok(())
}

fn cleanup_restore_location_pointers(root: &Path) -> Result<(), BackupServiceError> {
    let Ok(metadata) = read_pending_metadata(root) else {
        return Ok(());
    };
    let Some(parent) = root.parent() else {
        return Ok(());
    };
    let expected_pending = canonical(parent).map_err(io_err)?.join(PENDING_RESTORE_DIR);
    for pointer_dir in BTreeSet::from([
        PathBuf::from(metadata.current_data_dir),
        PathBuf::from(metadata.restore_locator_dir),
        PathBuf::from(metadata.options.data_dir),
    ]) {
        let pointer = pointer_dir.join(LOCATION_POINTER);
        let matches = read_text(&pointer)
            .ok()
            .map(|raw| PathBuf::from(raw.trim()))
            .is_some_and(|path| path == expected_pending);
        if matches {
            remove_file_if_present(&pointer)?;
            let folder = Disk::local().stat_blocking(&Location::local(&pointer_dir));
            if folder.is_ok_and(|stat| stat.is_folder()) {
                sync_directory(&pointer_dir)?;
            }
        }
    }
    Ok(())
}

// Runs the promotion with the live handle parked in `live_db`; the slot is
// emptied only when the handle is handed back or consumed by the promotion,
// so the caller can close whatever is still open when a step fails.
fn apply_pending_restore_inner(
    live_db: &mut Option<Database>,
    data_dir: &Path,
    root: &Path,
) -> Result<(Database, Option<PendingRestoreOutcome>), BackupServiceError> {
    let take_db = |live_db: &mut Option<Database>| {
        live_db
            .take()
            .expect("live database handle stays parked until the restore finishes")
    };
    if !exists(root) {
        return Ok((take_db(live_db), None));
    }
    if !is_file(&root.join(READY_MARKER)) {
        cleanup_restore_location_pointers(root)?;
        remove_tree(root).map_err(io_err)?;
        return Ok((take_db(live_db), None));
    }
    let db = live_db
        .as_ref()
        .expect("live database handle stays parked until the restore finishes");
    let metadata = read_pending_metadata(root)?;
    let ready_restore_id = read_text(&root.join(READY_MARKER)).map_err(io_err)?;
    if ready_restore_id.trim() != metadata.restore_id {
        return Err(BackupServiceError::Validation(
            "staged restore ready marker does not match its metadata".into(),
        ));
    }
    let mut journal = read_promotion_journal(root)?;
    if journal
        .as_ref()
        .is_some_and(|journal| journal.restore_id != metadata.restore_id)
    {
        return Err(BackupServiceError::Validation(
            "staged restore promotion journal belongs to another restore".into(),
        ));
    }
    if journal.is_none() {
        if !db
            .restore_target_is_pristine()
            .map_err(|error| BackupServiceError::Io(error.to_string()))?
        {
            return Err(BackupServiceError::NotPristine);
        }
        journal = Some(write_promotion_phase(
            root,
            &metadata.restore_id,
            PromotionPhase::Validated,
        )?);
        fail_after_phase_if_requested(PromotionPhase::Validated)?;
    }
    let _ = remove_file(&root.join(FAILURE_REPORT));

    let (manifest, restored_key) = if metadata.legacy {
        let expected_checksum = metadata.legacy_backup_checksum.as_deref().ok_or_else(|| {
            BackupServiceError::Validation("staged legacy restore has no database checksum".into())
        })?;
        if file_checksum(&root.join("backup.db"))? != expected_checksum {
            return Err(BackupServiceError::Validation(
                "staged legacy backup database failed checksum validation".into(),
            ));
        }
        let key = match db.encryption_key().cloned() {
            Some(key) => key,
            None => crate::persistence::encryption::ensure_encryption_key(Some(PathBuf::from(
                &metadata.current_data_dir,
            )))
            .map_err(BackupServiceError::KeyIncompatible)?,
        };
        if metadata
            .legacy_key_fingerprint
            .as_deref()
            .is_some_and(|expected| expected != encryption_key_fingerprint(&key))
        {
            return Err(BackupServiceError::KeyIncompatible(
                "the active target key changed after the legacy restore was staged".into(),
            ));
        }
        (None, key)
    } else {
        let manifest: BackupManifest =
            weaver_json::from_slice(&read(&root.join("manifest.json")).map_err(io_err)?)
                .map_err(|error| BackupServiceError::Validation(error.to_string()))?;
        let secrets: BackupInstanceSecrets =
            weaver_json::from_slice(&read(&root.join("instance-secrets.json")).map_err(io_err)?)
                .map_err(|error| BackupServiceError::Validation(error.to_string()))?;
        revalidate_logical_pending(db, root, &manifest)?;
        let key = crate::persistence::encryption::EncryptionKey::from_base64(
            &secrets.encryption_master_key,
        )
        .map_err(BackupServiceError::Validation)?;
        (Some((manifest, secrets)), key)
    };

    let sqlite_path = db
        .database_target()
        .sqlite_path()
        .map_err(|error| BackupServiceError::Io(error.to_string()))?;
    let db = if let Some(live_path) = sqlite_path {
        apply_sqlite_restore(
            live_db,
            root,
            &metadata,
            manifest.as_ref().map(|(manifest, _)| manifest),
            &restored_key,
            &mut journal,
            &live_path,
        )?
    } else {
        apply_postgres_restore(
            take_db(live_db),
            root,
            &metadata,
            manifest.as_ref().map(|(manifest, _)| manifest),
            &restored_key,
            &mut journal,
        )?
    };

    let pending_parent = root.parent().unwrap_or(data_dir).to_path_buf();
    let completed = root.with_file_name(format!(".restore-completed-{}", metadata.restore_id));
    rename(root, &completed).map_err(io_err)?;
    cleanup_restore_location_pointers(&completed)?;
    let _ = remove_tree(&completed);
    sync_directory(&pending_parent)?;
    Ok((
        db,
        Some(PendingRestoreOutcome {
            restore_id: metadata.restore_id,
        }),
    ))
}

// Runs the sqlite promotion with the live handle parked in `live_db`, so the
// caller can close whichever handle is still open when a step fails.
#[allow(clippy::too_many_arguments)]
fn apply_sqlite_restore(
    live_db: &mut Option<Database>,
    root: &Path,
    metadata: &PendingRestoreMetadata,
    manifest: Option<&BackupManifest>,
    restored_key: &crate::persistence::encryption::EncryptionKey,
    journal: &mut Option<PromotionJournal>,
    live_path: &Path,
) -> Result<Database, BackupServiceError> {
    let database_parent = live_path.parent().unwrap_or_else(|| Path::new("."));
    let preparing_dir =
        database_parent.join(format!(".weaver-restore-{}.preparing", metadata.restore_id));
    let preparing = preparing_dir.join("weaver.db");
    let prepared = database_parent.join(format!(
        ".weaver-restore-{}.prepared.db",
        metadata.restore_id
    ));
    let prepare_now = journal_phase(journal) < PromotionPhase::DatabasePrepared;
    if prepare_now {
        if exists(&preparing_dir) {
            remove_tree(&preparing_dir).map_err(io_err)?;
        }
        remove_file_if_present(&prepared)?;
        create_folder(&preparing_dir).map_err(io_err)?;
        set_directory_owner_only(&preparing_dir)?;
        let mut prepared_db = Database::open(&preparing)
            .map_err(|error| BackupServiceError::Io(error.to_string()))?;
        set_file_owner_only(&preparing)?;
        prepared_db.set_encryption_key(restored_key.clone());
        if let Err(error) = import_restore_payload(&prepared_db, root, metadata, manifest) {
            let _ = prepared_db.close();
            let _ = remove_tree(&preparing_dir);
            return Err(error);
        }
        validate_restored_database(&prepared_db, manifest)?;
        set_database_restore_marker(&prepared_db, &metadata.restore_id)?;
        prepared_db
            .checkpoint_sqlite()
            .map_err(|error| BackupServiceError::Io(error.to_string()))?;
        prepared_db
            .close()
            .map_err(|error| BackupServiceError::Io(error.to_string()))?;
        remove_sqlite_sidecars(&preparing)?;
        sync_file(&preparing)?;
        rename(&preparing, &prepared).map_err(io_err)?;
        Disk::local()
            .remove_dir_blocking(&Location::local(&preparing_dir))
            .map_err(io_err)?;
        sync_directory(database_parent)?;
        *journal = Some(write_promotion_phase(
            root,
            &metadata.restore_id,
            PromotionPhase::DatabasePrepared,
        )?);
        fail_after_phase_if_requested(PromotionPhase::DatabasePrepared)?;
    }

    if !prepare_now && exists(&prepared) {
        let mut prepared_db = Database::open(&prepared)
            .map_err(|error| BackupServiceError::Validation(error.to_string()))?;
        prepared_db.set_encryption_key(restored_key.clone());
        require_database_restore_marker(&prepared_db, &metadata.restore_id)?;
        validate_restored_database(&prepared_db, manifest)?;
        prepared_db
            .checkpoint_sqlite()
            .map_err(|error| BackupServiceError::Io(error.to_string()))?;
        prepared_db
            .close()
            .map_err(|error| BackupServiceError::Io(error.to_string()))?;
        remove_sqlite_sidecars(&prepared)?;
        sync_file(&prepared)?;
    }

    let mut db = live_db
        .take()
        .expect("sqlite restore steps start with the live database handle");
    let target = db.database_target().clone();
    if journal_phase(journal) < PromotionPhase::DatabaseInstalled {
        if exists(&prepared) {
            let checkpoint = db.checkpoint_sqlite();
            let closed = db.close();
            checkpoint.map_err(|error| BackupServiceError::Io(error.to_string()))?;
            closed.map_err(|error| BackupServiceError::Io(error.to_string()))?;
            remove_sqlite_sidecars(live_path)?;
            replace_sqlite_database(&prepared, live_path)?;
        } else {
            if !is_file(live_path) {
                *live_db = Some(db);
                return Err(BackupServiceError::Validation(
                    "prepared restore database disappeared before promotion".into(),
                ));
            }
            db.set_encryption_key(restored_key.clone());
            let validated = require_database_restore_marker(&db, &metadata.restore_id)
                .map_err(|_| {
                    BackupServiceError::Validation(
                        "prepared restore database disappeared before it was installed".into(),
                    )
                })
                .and_then(|()| validate_restored_database(&db, manifest));
            if let Err(error) = validated {
                *live_db = Some(db);
                return Err(error);
            }
            let checkpoint = db.checkpoint_sqlite();
            let closed = db.close();
            checkpoint.map_err(|error| BackupServiceError::Io(error.to_string()))?;
            closed.map_err(|error| BackupServiceError::Io(error.to_string()))?;
            remove_sqlite_sidecars(live_path)?;
        }
        *journal = Some(write_promotion_phase(
            root,
            &metadata.restore_id,
            PromotionPhase::DatabaseInstalled,
        )?);
        fail_after_phase_if_requested(PromotionPhase::DatabaseInstalled)?;
    } else {
        db.close()
            .map_err(|error| BackupServiceError::Io(error.to_string()))?;
    }

    cleanup_sqlite_replacement_backup(&prepared)?;
    activate_restore_key(metadata, restored_key)?;
    *journal = Some(write_promotion_phase(
        root,
        &metadata.restore_id,
        PromotionPhase::KeyPromoted,
    )?);
    fail_after_phase_if_requested(PromotionPhase::KeyPromoted)?;
    let mut restored =
        Database::open_target(target).map_err(|error| BackupServiceError::Io(error.to_string()))?;
    restored.set_encryption_key(restored_key.clone());
    let restored = live_db.insert(restored);
    validate_restored_database(restored, manifest)?;
    clear_database_restore_marker(restored, &metadata.restore_id)?;
    restored
        .checkpoint_sqlite()
        .map_err(|error| BackupServiceError::Io(error.to_string()))?;
    Ok(live_db
        .take()
        .expect("restored database handle is parked until promotion completes"))
}

fn apply_postgres_restore(
    mut db: Database,
    root: &Path,
    metadata: &PendingRestoreMetadata,
    manifest: Option<&BackupManifest>,
    restored_key: &crate::persistence::encryption::EncryptionKey,
    journal: &mut Option<PromotionJournal>,
) -> Result<Database, BackupServiceError> {
    if journal_phase(journal) < PromotionPhase::DatabaseInstalled {
        import_restore_payload(&db, root, metadata, manifest)?;
        *journal = Some(write_promotion_phase(
            root,
            &metadata.restore_id,
            PromotionPhase::DatabaseInstalled,
        )?);
        fail_after_phase_if_requested(PromotionPhase::DatabaseInstalled)?;
    }
    activate_restore_key(metadata, restored_key)?;
    db.set_encryption_key(restored_key.clone());
    *journal = Some(write_promotion_phase(
        root,
        &metadata.restore_id,
        PromotionPhase::KeyPromoted,
    )?);
    fail_after_phase_if_requested(PromotionPhase::KeyPromoted)?;
    validate_restored_database(&db, manifest)?;
    Ok(db)
}

fn import_restore_payload(
    db: &Database,
    root: &Path,
    metadata: &PendingRestoreMetadata,
    manifest: Option<&BackupManifest>,
) -> Result<(), BackupServiceError> {
    fail_database_import_if_requested()?;
    if metadata.legacy {
        db.import_stable_state(&root.join("backup.db"))
            .map_err(|error| BackupServiceError::Validation(error.to_string()))
    } else {
        let manifest = manifest.ok_or_else(|| {
            BackupServiceError::Validation("logical restore has no manifest".into())
        })?;
        db.import_logical_backup(
            &root.join("tables"),
            &manifest.tables,
            manifest.weaver_schema_version,
        )
        .map_err(|error| BackupServiceError::Validation(error.to_string()))
    }
}

fn activate_restore_key(
    metadata: &PendingRestoreMetadata,
    restored_key: &crate::persistence::encryption::EncryptionKey,
) -> Result<(), BackupServiceError> {
    let promoted = promote_restore_encryption_key(
        Some(PathBuf::from(&metadata.options.data_dir)),
        &restored_key.to_base64(),
    )
    .map_err(BackupServiceError::KeyIncompatible)?;
    if promoted.to_base64() != restored_key.to_base64() {
        return Err(BackupServiceError::KeyIncompatible(
            "promoted encryption key does not match the staged bundle".into(),
        ));
    }
    Ok(())
}

pub(crate) fn encryption_key_fingerprint(
    key: &crate::persistence::encryption::EncryptionKey,
) -> String {
    blake3::hash(key.to_base64().as_bytes())
        .to_hex()
        .to_string()
}

fn database_restore_marker(db: &Database) -> Result<Option<String>, BackupServiceError> {
    let datastore = db.datastore();
    db.run_sql_blocking(async move {
        SqlRuntime::execute(
            datastore.write_exec(),
            "CREATE TABLE IF NOT EXISTS weaver_internal_metadata (
                key TEXT PRIMARY KEY NOT NULL,
                value TEXT NOT NULL
            )",
            &[],
        )
        .await?;
        SqlRuntime::fetch_optional(
            datastore.read_exec(),
            "SELECT value FROM weaver_internal_metadata WHERE key = {}",
            &[SqlArg::Text(DATABASE_RESTORE_MARKER_KEY.into())],
        )
        .await?
        .map(|row| row.text("value"))
        .transpose()
    })
    .map_err(|error| BackupServiceError::Io(error.to_string()))
}

fn set_database_restore_marker(db: &Database, restore_id: &str) -> Result<(), BackupServiceError> {
    let datastore = db.datastore();
    let restore_id = restore_id.to_string();
    db.run_sql_blocking(async move {
        SqlRuntime::execute(
            datastore.write_exec(),
            "CREATE TABLE IF NOT EXISTS weaver_internal_metadata (
                key TEXT PRIMARY KEY NOT NULL,
                value TEXT NOT NULL
            )",
            &[],
        )
        .await?;
        SqlRuntime::execute(
            datastore.write_exec(),
            "INSERT INTO weaver_internal_metadata (key, value)
             VALUES ({}, {})
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            &[
                SqlArg::Text(DATABASE_RESTORE_MARKER_KEY.into()),
                SqlArg::Text(restore_id),
            ],
        )
        .await?;
        Ok(())
    })
    .map_err(|error| BackupServiceError::Io(error.to_string()))
}

fn require_database_restore_marker(
    db: &Database,
    restore_id: &str,
) -> Result<(), BackupServiceError> {
    if database_restore_marker(db)?.as_deref() == Some(restore_id) {
        Ok(())
    } else {
        Err(BackupServiceError::Validation(
            "database restore marker does not match the pending restore".into(),
        ))
    }
}

fn clear_database_restore_marker(
    db: &Database,
    restore_id: &str,
) -> Result<(), BackupServiceError> {
    let Some(marker) = database_restore_marker(db)? else {
        return Ok(());
    };
    if marker != restore_id {
        return Err(BackupServiceError::Validation(
            "database restore marker belongs to another restore".into(),
        ));
    }
    let datastore = db.datastore();
    db.run_sql_blocking(async move {
        SqlRuntime::execute(
            datastore.write_exec(),
            "DELETE FROM weaver_internal_metadata WHERE key = {}",
            &[SqlArg::Text(DATABASE_RESTORE_MARKER_KEY.into())],
        )
        .await?;
        Ok(())
    })
    .map_err(|error| BackupServiceError::Io(error.to_string()))
}

fn validate_restored_database(
    db: &Database,
    manifest: Option<&BackupManifest>,
) -> Result<(), BackupServiceError> {
    let encryption_key = db.encryption_key().ok_or_else(|| {
        BackupServiceError::Validation(
            "restored database has no active encryption master key".into(),
        )
    })?;
    db.validate_encrypted_credentials(encryption_key)
        .map_err(|error| {
            BackupServiceError::Validation(format!(
                "restored database does not match its encryption master key: {error}"
            ))
        })?;
    let config = db
        .load_config()
        .map_err(|error| BackupServiceError::Validation(error.to_string()))?;
    config
        .validate()
        .map_err(|errors| BackupServiceError::Validation(errors.join("; ")))?;
    if let Some(manifest) = manifest {
        db.validate_logical_backup_import(&manifest.tables)
            .map_err(|error| BackupServiceError::Validation(error.to_string()))?;
    }
    Ok(())
}

fn journal_phase(journal: &Option<PromotionJournal>) -> PromotionPhase {
    journal
        .as_ref()
        .map_or(PromotionPhase::Validated, |journal| journal.phase)
}

fn read_pending_metadata(root: &Path) -> Result<PendingRestoreMetadata, BackupServiceError> {
    weaver_json::from_slice(&read(&root.join(PENDING_METADATA)).map_err(io_err)?)
        .map_err(|error| BackupServiceError::Validation(error.to_string()))
}

fn read_promotion_journal(root: &Path) -> Result<Option<PromotionJournal>, BackupServiceError> {
    let path = root.join(PROMOTION_JOURNAL);
    if !exists(&path) {
        return Ok(None);
    }
    weaver_json::from_slice(&read(&path).map_err(io_err)?)
        .map(Some)
        .map_err(|error| BackupServiceError::Validation(error.to_string()))
}

fn write_promotion_phase(
    root: &Path,
    restore_id: &str,
    phase: PromotionPhase,
) -> Result<PromotionJournal, BackupServiceError> {
    let journal = PromotionJournal {
        restore_id: restore_id.to_string(),
        phase,
    };
    write_atomic_owner_only_json(&root.join(PROMOTION_JOURNAL), &journal)?;
    sync_directory(root)?;
    Ok(journal)
}

fn sync_file(path: &Path) -> Result<(), BackupServiceError> {
    Disk::local()
        .sync_blocking(&Location::local(path))
        .map(|synced| synced.noted(&Location::local(path)))
        .map_err(io_err)
}

fn remove_file_if_present(path: &Path) -> Result<(), BackupServiceError> {
    match remove_file(path) {
        Ok(()) => Ok(()),
        Err(error) if error.cause() == Cause::NotFound => Ok(()),
        Err(error) => Err(io_err(error)),
    }
}

fn remove_sqlite_sidecars(database: &Path) -> Result<(), BackupServiceError> {
    let raw = database.as_os_str().to_string_lossy();
    for suffix in ["-wal", "-shm"] {
        remove_file_if_present(Path::new(&format!("{raw}{suffix}")))?;
    }
    Ok(())
}

#[cfg(not(windows))]
fn cleanup_sqlite_replacement_backup(_prepared: &Path) -> Result<(), BackupServiceError> {
    Ok(())
}

#[cfg(windows)]
fn cleanup_sqlite_replacement_backup(prepared: &Path) -> Result<(), BackupServiceError> {
    remove_file_if_present(&prepared.with_extension("original.db"))
}

#[cfg(not(windows))]
fn replace_sqlite_database(prepared: &Path, live: &Path) -> Result<(), BackupServiceError> {
    rename(prepared, live).map_err(io_err)?;
    sync_directory(live.parent().unwrap_or_else(|| Path::new(".")))
}

#[cfg(windows)]
fn replace_sqlite_database(prepared: &Path, live: &Path) -> Result<(), BackupServiceError> {
    use std::os::windows::ffi::OsStrExt as _;
    use std::ptr;
    use windows_sys::Win32::Storage::FileSystem::{REPLACEFILE_WRITE_THROUGH, ReplaceFileW};

    if !exists(live) {
        rename(prepared, live).map_err(io_err)?;
        return Ok(());
    }
    let backup_path = prepared.with_extension("original.db");
    remove_file_if_present(&backup_path)?;
    let wide = |path: &Path| {
        path.as_os_str()
            .encode_wide()
            .chain(std::iter::once(0))
            .collect::<Vec<_>>()
    };
    let live_wide = wide(live);
    let prepared_wide = wide(prepared);
    let backup_wide = wide(&backup_path);
    let result = unsafe {
        ReplaceFileW(
            live_wide.as_ptr(),
            prepared_wide.as_ptr(),
            backup_wide.as_ptr(),
            REPLACEFILE_WRITE_THROUGH,
            ptr::null(),
            ptr::null(),
        )
    };
    if result == 0 {
        return Err(io_err(std::io::Error::last_os_error()));
    }
    remove_file_if_present(&backup_path)?;
    sync_directory(live.parent().unwrap_or_else(|| Path::new(".")))
}

fn revalidate_logical_pending(
    db: &Database,
    root: &Path,
    manifest: &BackupManifest,
) -> Result<(), BackupServiceError> {
    validate_manifest(db, manifest)?;
    verify_table_parts(root, &manifest.tables)
        .map_err(|error| BackupServiceError::Validation(error.to_string()))?;
    let expected_secrets = manifest
        .part_checksums
        .get("instance-secrets.json")
        .ok_or_else(|| {
            BackupServiceError::Validation("logical bundle has no instance-secrets checksum".into())
        })?;
    if &file_checksum(&root.join("instance-secrets.json"))? != expected_secrets {
        return Err(BackupServiceError::Validation(
            "staged instance secrets failed checksum validation".into(),
        ));
    }

    Ok(())
}

pub(crate) fn file_checksum(path: &Path) -> Result<String, BackupServiceError> {
    let file = Disk::local()
        .open_blocking(&Location::local(path), OpenMode::Read)
        .map_err(io_err)?;
    let mut offset = 0;
    let mut hasher = blake3_scryer_media::Hasher::new();
    let mut buffer = vec![0_u8; 1 << 20];
    loop {
        match file.read_at(offset, &mut buffer) {
            Ok(0) => return Ok(hasher.finalize().to_hex().to_string()),
            Ok(read) => {
                hasher.update(&buffer[..read]);
                offset += read as u64;
            }
            Err(error) if error.cause() == Cause::Other(std::io::ErrorKind::Interrupted) => {}
            Err(error) => return Err(io_err(error)),
        }
    }
}

fn copy_tree(source: &Path, destination: &Path) -> Result<(), BackupServiceError> {
    let disk = Disk::local();
    for entry in disk
        .list_blocking(&Location::local(source))
        .map_err(io_err)?
    {
        let entry = entry.map_err(io_err)?;
        let kind = entry.kind_blocking().map_err(io_err)?;
        let name = entry.name();
        let target = destination.join(&name);
        match kind {
            EntryKind::Folder => {
                create_folder(&target).map_err(io_err)?;
                set_directory_owner_only(&target)?;
                copy_tree(&source.join(&name), &target)?;
                sync_directory(&target)?;
            }
            EntryKind::File => {
                disk.copy_blocking(&entry.at(), &Location::local(&target))
                    .map_err(io_err)?;
                set_file_owner_only(&target)?;
                sync_file(&target)?;
            }
            EntryKind::Link | EntryKind::Other => {
                return Err(BackupServiceError::Validation(
                    "prepared restore contains a link or unsupported entry".into(),
                ));
            }
        }
    }
    Ok(())
}

fn exists(path: &Path) -> bool {
    Disk::local()
        .exists_blocking(&Location::local(path))
        .unwrap_or(false)
}

// Whether anything has the name, a link that leads nowhere too.
fn is_taken(path: &Path) -> bool {
    Disk::local()
        .stat_entry_blocking(&Location::local(path))
        .is_ok()
}

fn is_file(path: &Path) -> bool {
    Disk::local()
        .stat_blocking(&Location::local(path))
        .is_ok_and(|stat| stat.is_plain_file())
}

fn canonical(path: &Path) -> store::Result<PathBuf> {
    Ok(Disk::local()
        .canonicalize_blocking(&Location::local(path))?
        .into_local()?)
}

fn read(path: &Path) -> store::Result<Vec<u8>> {
    Disk::local().read_blocking(&Location::local(path))
}

fn read_text(path: &Path) -> store::Result<String> {
    String::from_utf8(read(path)?).map_err(|_| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "stream did not contain valid UTF-8",
        )
        .into()
    })
}

fn create_folder(path: &Path) -> store::Result<()> {
    Disk::local().create_dir_blocking(&Location::local(path))
}

fn rename(from: &Path, to: &Path) -> store::Result<()> {
    Disk::local().rename_blocking(&Location::local(from), &Location::local(to))
}

fn remove_file(path: &Path) -> store::Result<()> {
    Disk::local().remove_file_blocking(&Location::local(path))
}

fn remove_tree(path: &Path) -> store::Result<()> {
    Disk::local().remove_dir_all_blocking(&Location::local(path))
}

fn write_owner_only_json(path: &Path, value: &impl Serialize) -> Result<(), BackupServiceError> {
    let bytes = weaver_json::to_vec_pretty(value)
        .map_err(|error| BackupServiceError::Validation(error.to_string()))?;
    write_owner_only(path, &bytes)
}

fn write_atomic_owner_only_json(
    path: &Path,
    value: &impl Serialize,
) -> Result<(), BackupServiceError> {
    let bytes = weaver_json::to_vec_pretty(value)
        .map_err(|error| BackupServiceError::Validation(error.to_string()))?;
    write_atomic_owner_only(path, &bytes)
}

fn write_location_pointer(
    target_data_dir: &Path,
    pending_root: &Path,
) -> Result<(), BackupServiceError> {
    create_dir_all_durable(target_data_dir)?;
    let mut bytes = pending_root.to_string_lossy().as_bytes().to_vec();
    bytes.push(b'\n');
    write_owner_only(&target_data_dir.join(LOCATION_POINTER), &bytes)?;
    sync_directory(target_data_dir)
}

fn write_atomic_owner_only(path: &Path, bytes: &[u8]) -> Result<(), BackupServiceError> {
    let parent = path.parent().unwrap_or_else(|| Path::new("."));
    let temporary = parent.join(format!(
        ".{}-{}.tmp",
        path.file_name()
            .and_then(|name| name.to_str())
            .unwrap_or("restore"),
        std::process::id()
    ));
    remove_file_if_present(&temporary)?;
    write_owner_only(&temporary, bytes)?;
    replace_atomic_file(&temporary, path)?;
    sync_directory(parent)
}

#[cfg(not(windows))]
fn replace_atomic_file(source: &Path, destination: &Path) -> Result<(), BackupServiceError> {
    rename(source, destination).map_err(io_err)
}

#[cfg(windows)]
fn replace_atomic_file(source: &Path, destination: &Path) -> Result<(), BackupServiceError> {
    use std::os::windows::ffi::OsStrExt as _;
    use windows_sys::Win32::Storage::FileSystem::{
        MOVEFILE_REPLACE_EXISTING, MOVEFILE_WRITE_THROUGH, MoveFileExW,
    };

    let wide = |path: &Path| {
        path.as_os_str()
            .encode_wide()
            .chain(std::iter::once(0))
            .collect::<Vec<_>>()
    };
    let source = wide(source);
    let destination = wide(destination);
    let result = unsafe {
        MoveFileExW(
            source.as_ptr(),
            destination.as_ptr(),
            MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH,
        )
    };
    if result == 0 {
        Err(io_err(std::io::Error::last_os_error()))
    } else {
        Ok(())
    }
}

fn write_owner_only(path: &Path, bytes: &[u8]) -> Result<(), BackupServiceError> {
    let file = Disk::local()
        .open_blocking(&Location::local(path), OpenMode::CreateNewPrivate)
        .map_err(io_err)?;
    let result = set_file_owner_only(path)
        .and_then(|()| file.write_all_at(0, bytes).map_err(io_err))
        .and_then(|()| file.sync().map_err(io_err))
        .map(|synced| synced.noted(&Location::local(path)));
    if result.is_err() {
        drop(file);
        let _ = remove_file(path);
    }
    result
}

fn set_file_owner_only(path: &Path) -> Result<(), BackupServiceError> {
    permissions::set_file_owner_only(path).map_err(io_err)
}

fn set_directory_owner_only(path: &Path) -> Result<(), BackupServiceError> {
    permissions::set_directory_owner_only(path).map_err(io_err)
}

fn create_dir_all_durable(path: &Path) -> Result<(), BackupServiceError> {
    let mut existing = path;
    loop {
        match Disk::local().stat_entry_blocking(&Location::local(existing)) {
            Ok(_) => break,
            Err(error) if error.cause() == Cause::NotFound => {
                existing = existing.parent().ok_or_else(|| {
                    BackupServiceError::Validation(
                        "restore directory has no existing ancestor".into(),
                    )
                })?;
            }
            Err(error) => return Err(io_err(error)),
        }
    }
    Disk::local()
        .create_dir_all_blocking(&Location::local(path))
        .map_err(io_err)?;
    let mut current = path;
    loop {
        sync_directory(current)?;
        if current == existing {
            break;
        }
        current = current.parent().ok_or_else(|| {
            BackupServiceError::Validation("restore directory escaped its existing ancestor".into())
        })?;
    }
    Ok(())
}

#[cfg(unix)]
fn sync_directory(path: &Path) -> Result<(), BackupServiceError> {
    Disk::local()
        .sync_blocking(&Location::local(path))
        .map(|synced| synced.noted(&Location::local(path)))
        .map_err(io_err)
}

#[cfg(not(unix))]
fn sync_directory(_path: &Path) -> Result<(), BackupServiceError> {
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ready_location_pointer_wins_over_an_incomplete_direct_staging_directory() {
        let launch = tempfile::tempdir().unwrap();
        let staged = tempfile::tempdir().unwrap();
        std::fs::create_dir(launch.path().join(PENDING_RESTORE_DIR)).unwrap();
        let pending = staged.path().join(PENDING_RESTORE_DIR);
        std::fs::create_dir(&pending).unwrap();
        std::fs::write(pending.join(READY_MARKER), b"ready").unwrap();
        std::fs::write(
            launch.path().join(LOCATION_POINTER),
            format!("{}\n", pending.display()),
        )
        .unwrap();

        assert_eq!(pending_restore_path(launch.path()), pending);
    }

    #[test]
    fn location_pointer_never_overwrites_an_existing_restore_reservation() {
        let target = tempfile::tempdir().unwrap();
        let pointer = target.path().join(LOCATION_POINTER);
        std::fs::write(&pointer, b"/existing/restore-pending\n").unwrap();

        assert!(write_location_pointer(target.path(), Path::new("/new/restore-pending")).is_err());
        assert_eq!(
            std::fs::read_to_string(pointer).unwrap(),
            "/existing/restore-pending\n"
        );
    }

    #[test]
    fn startup_cleanup_removes_all_pointers_from_interrupted_staging_and_completion() {
        for prefix in [".restore-pending-", ".restore-completed-"] {
            let launch = tempfile::tempdir().unwrap();
            let current = tempfile::tempdir().unwrap();
            let target = tempfile::tempdir().unwrap();
            let restore_id = format!("test-{}", prefix.trim_matches(['.', '-']));
            let abandoned = current.path().join(format!("{prefix}{restore_id}"));
            std::fs::create_dir(&abandoned).unwrap();
            let metadata = PendingRestoreMetadata {
                restore_id,
                legacy: false,
                current_data_dir: current.path().display().to_string(),
                restore_locator_dir: launch.path().display().to_string(),
                legacy_key_fingerprint: None,
                legacy_backup_checksum: None,
                options: RestoreOptions {
                    data_dir: target.path().display().to_string(),
                    intermediate_dir: None,
                    complete_dir: None,
                    category_remaps: Vec::new(),
                },
            };
            write_owner_only_json(&abandoned.join(PENDING_METADATA), &metadata).unwrap();
            let expected_pending = std::fs::canonicalize(current.path())
                .unwrap()
                .join(PENDING_RESTORE_DIR);
            write_location_pointer(launch.path(), &expected_pending).unwrap();
            write_location_pointer(target.path(), &expected_pending).unwrap();

            cleanup_completed_restores(launch.path()).unwrap();

            assert!(!abandoned.exists());
            assert!(!launch.path().join(LOCATION_POINTER).exists());
            assert!(!target.path().join(LOCATION_POINTER).exists());
        }
    }

    #[test]
    fn staging_refuses_an_existing_location_reservation() {
        let extracted = tempfile::tempdir().unwrap();
        let current = tempfile::tempdir().unwrap();
        std::fs::write(
            current.path().join(LOCATION_POINTER),
            "/other/restore-pending\n",
        )
        .unwrap();
        let metadata = PendingRestoreMetadata {
            restore_id: "reserved".into(),
            legacy: false,
            current_data_dir: current.path().display().to_string(),
            restore_locator_dir: current.path().display().to_string(),
            legacy_key_fingerprint: None,
            legacy_backup_checksum: None,
            options: RestoreOptions {
                data_dir: current.path().display().to_string(),
                intermediate_dir: None,
                complete_dir: None,
                category_remaps: Vec::new(),
            },
        };

        assert!(matches!(
            stage_pending_restore(extracted.path(), current.path(), &metadata),
            Err(BackupServiceError::Validation(_))
        ));
    }
}
