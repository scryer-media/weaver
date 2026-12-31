// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use crate::operations::recovery::credentials::StoredCredentialQueries;
use crate::settings::service::SettingsServiceQueries;
use std::path::{Path, PathBuf};

use tracing::info;
use weaver_server_disk::store::{Disk, Location};

use crate::persistence::database_target::DatabaseTarget;
use crate::persistence::encryption::MasterKeyFault;
use crate::settings::Config;
use crate::{Database, StateError};

use super::database_target::is_explicit_config_file;
pub use super::database_target::resolve_database_paths;

pub fn open_db_and_config(
    config_path: &Path,
) -> Result<(Database, Config), Box<dyn std::error::Error>> {
    finish_open_db_and_config(config_path, open_database(config_path)?)
}

pub fn open_database(config_path: &Path) -> Result<Database, Box<dyn std::error::Error>> {
    let target = DatabaseTarget::resolve(config_path)?;

    if let DatabaseTarget::SqlitePath(path) = &target
        && let Some(parent) = path.parent()
    {
        Disk::local().create_dir_all_blocking(&Location::local(parent))?;
    }
    Ok(Database::open_target(target)?)
}

// Read one stored setting without opening the database for use: no
// migrations, no pool, nothing created. For code that needs a value before
// [`open_database`] has finished, while a schema upgrade may be holding the
// database. Any failure — no database yet, a schema without the table, a
// locked file — reads as unset.
pub async fn peek_setting(config_path: &Path, key: &str) -> Option<String> {
    use sqlx::Connection;

    const SQLITE_QUERY: &str = "SELECT value FROM settings WHERE key = ?1";
    const POSTGRES_QUERY: &str = "SELECT value FROM settings WHERE key = $1";
    match DatabaseTarget::resolve(config_path).ok()? {
        DatabaseTarget::PostgresUrl(url) => {
            let mut connection = sqlx::PgConnection::connect(&url).await.ok()?;
            let value = sqlx::query_scalar::<_, String>(POSTGRES_QUERY)
                .bind(key)
                .fetch_optional(&mut connection)
                .await
                .ok()
                .flatten();
            let _ = connection.close().await;
            value
        }
        target => {
            let path = target.sqlite_path().ok()??;
            let options = sqlx::sqlite::SqliteConnectOptions::new()
                .filename(path)
                .read_only(true)
                .busy_timeout(std::time::Duration::from_millis(500));
            let mut connection = sqlx::SqliteConnection::connect_with(&options).await.ok()?;
            let value = sqlx::query_scalar::<_, String>(SQLITE_QUERY)
                .bind(key)
                .fetch_optional(&mut connection)
                .await
                .ok()
                .flatten();
            let _ = connection.close().await;
            value
        }
    }
}

pub fn finish_open_db_and_config(
    config_path: &Path,
    mut db: Database,
) -> Result<(Database, Config), Box<dyn std::error::Error>> {
    let (_db_path, toml_path) = resolve_database_paths(config_path);

    if let Some(ref toml) = toml_path {
        bootstrap_encryption_for_toml_import(config_path, toml, &mut db)?;
        if db.migrate_from_toml(toml)? {
            info!(toml = %toml.display(), "migrated config from TOML to database");
        }
    }

    let config = db.load_config()?;
    Ok((db, config))
}

fn bootstrap_encryption_for_toml_import(
    config_path: &Path,
    toml_path: &Path,
    db: &mut Database,
) -> Result<(), Box<dyn std::error::Error>> {
    let disk = Disk::local();
    let toml_at = Location::local(toml_path);
    if !disk.exists_blocking(&toml_at).unwrap_or(false) || !db.is_empty()? {
        return Ok(());
    }

    let contents = disk.read_to_string_blocking(&toml_at)?;
    let config: Config = toml::from_str(&contents)
        .map_err(|e| format!("failed to parse TOML before encryption bootstrap: {e}"))?;
    let data_dir = if config.data_dir.is_empty() {
        default_data_dir_for_config_path(config_path)
    } else {
        PathBuf::from(config.data_dir)
    };

    let key = crate::persistence::encryption::ensure_encryption_key(Some(data_dir))?;
    db.set_encryption_key(key);
    Ok(())
}

pub fn default_data_dir_for_config_path(config_path: &Path) -> PathBuf {
    if is_explicit_config_file(config_path) {
        config_path
            .parent()
            .filter(|parent| !parent.is_empty())
            .unwrap_or_else(|| Path::new("."))
            .to_path_buf()
    } else {
        config_path.to_path_buf()
    }
}

// Which step of putting the instance's encryption key to use failed.
#[derive(Debug, thiserror::Error)]
pub enum EncryptionBootstrapFault {
    #[error("inspect encrypted credential state: {0}")]
    Inspect(StateError),
    #[error("{error}; data directory: {}; key store: {key_store}", .data_dir.display())]
    Key {
        // Boxed for the same reason as the cause below.
        error: Box<MasterKeyFault>,
        data_dir: PathBuf,
        key_store: String,
    },
    #[error(
        "validate encryption key against persisted state in data directory {} using {key_store}: {error}",
        .data_dir.display()
    )]
    Validate {
        // Boxed: with the folder and the key store beside it, the cause
        // would pass the size a returned error may have.
        error: Box<StateError>,
        data_dir: PathBuf,
        key_store: String,
    },
    #[error("encrypt existing credentials: {0}")]
    Credentials(StateError),
    #[error("encrypt existing torrent and RSS secrets: {0}")]
    Secrets(StateError),
    #[error("reload config after setting encryption key: {0}")]
    Reload(StateError),
}

pub fn bootstrap_encryption(
    data_dir: &Path,
    db: &mut Database,
    config: &mut Config,
) -> Result<(), EncryptionBootstrapFault> {
    if db.encryption_key().is_none() {
        let key_store =
            crate::persistence::encryption::key_store_description(Some(data_dir.to_path_buf()));
        let encrypted_credentials_exist = db
            .has_encrypted_credentials()
            .map_err(EncryptionBootstrapFault::Inspect)?;
        let key = crate::persistence::encryption::ensure_encryption_key_for_state(
            Some(data_dir.to_path_buf()),
            encrypted_credentials_exist,
        )
        .map_err(|error| EncryptionBootstrapFault::Key {
            error: Box::new(error),
            data_dir: data_dir.to_path_buf(),
            key_store: key_store.clone(),
        })?;
        db.validate_encrypted_credentials(&key).map_err(|error| {
            EncryptionBootstrapFault::Validate {
                error: Box::new(error),
                data_dir: data_dir.to_path_buf(),
                key_store,
            }
        })?;
        db.set_encryption_key(key);
    }
    db.migrate_plaintext_credentials()
        .map_err(EncryptionBootstrapFault::Credentials)?;
    db.seal_stored_secrets()
        .map_err(EncryptionBootstrapFault::Secrets)?;

    let saved_data_dir = config.data_dir.clone();
    let mut reloaded = db.load_config().map_err(EncryptionBootstrapFault::Reload)?;
    if reloaded.data_dir.is_empty() {
        reloaded.data_dir = saved_data_dir;
    }
    *config = reloaded;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::settings::persistence::SettingsPersistenceQueries;
    use std::io::Write;
    use std::path::PathBuf;

    fn write_test_config(path: &Path, data_dir: &Path) {
        let mut file = std::fs::File::create(path).unwrap();
        write!(
            file,
            r#"
data_dir = "{}"

[[servers]]
id = 1
host = "news.example.com"
port = 443
tls = true
username = "user"
password = "pass"
connections = 10
active = true
"#,
            // A TOML basic string escapes the backslashes of a Windows path.
            data_dir.display().to_string().replace('\\', "\\\\")
        )
        .unwrap();
    }

    #[tokio::test]
    async fn peek_setting_reads_a_stored_value_without_creating_a_database() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(peek_setting(dir.path(), "http_bind_address").await, None);
        assert!(!dir.path().join("weaver.db").exists());

        let db = open_database(dir.path()).unwrap();
        db.set_setting("http_bind_address", "0.0.0.0").unwrap();
        assert_eq!(
            peek_setting(dir.path(), "http_bind_address")
                .await
                .as_deref(),
            Some("0.0.0.0")
        );
        assert_eq!(peek_setting(dir.path(), "absent").await, None);
        drop(db);
    }

    #[test]
    fn resolve_database_paths_treats_migrated_toml_as_file() {
        let dir = tempfile::tempdir().unwrap();
        let migrated_path = dir.path().join("weaver.toml.migrated");
        write_test_config(&migrated_path, &dir.path().join("data"));

        let (db_path, toml_path) = resolve_database_paths(&migrated_path);

        assert_eq!(db_path, dir.path().join("weaver.db"));
        assert_eq!(toml_path, Some(migrated_path));
    }

    #[test]
    fn relative_toml_default_data_dir_uses_current_directory() {
        assert_eq!(
            default_data_dir_for_config_path(Path::new("weaver.toml")),
            PathBuf::from(".")
        );
    }

    #[test]
    fn migrated_toml_default_data_dir_uses_parent_directory() {
        assert_eq!(
            default_data_dir_for_config_path(Path::new("/tmp/weaver.toml.migrated")),
            PathBuf::from("/tmp")
        );
    }

    #[test]
    fn existing_extensionless_config_file_default_data_dir_uses_parent_directory() {
        let dir = tempfile::tempdir().unwrap();
        let config_path = dir.path().join("weaver-config");
        std::fs::write(&config_path, "").unwrap();

        assert_eq!(
            default_data_dir_for_config_path(&config_path),
            dir.path().to_path_buf()
        );
    }

    #[test]
    fn open_db_and_config_imports_migrated_toml_without_renaming_again() {
        let dir = tempfile::tempdir().unwrap();
        let data_dir = dir.path().join("data");
        let migrated_path = dir.path().join("weaver.toml.migrated");
        write_test_config(&migrated_path, &data_dir);

        let (_db, config) = open_db_and_config(&migrated_path).unwrap();

        assert_eq!(config.data_dir, data_dir.display().to_string());
        assert_eq!(config.servers.len(), 1);
        assert_eq!(config.servers[0].password, Some("pass".to_string()));
        assert!(data_dir.join("encryption.key").exists());
        assert!(migrated_path.exists());
        assert!(!dir.path().join("weaver.toml.toml.migrated").exists());
    }

    #[test]
    fn bootstrap_encryption_reuses_toml_import_key() {
        let dir = tempfile::tempdir().unwrap();
        let data_dir = dir.path().join("data");
        let toml_path = dir.path().join("weaver.toml");
        write_test_config(&toml_path, &data_dir);

        let (mut db, mut config) = open_db_and_config(&toml_path).unwrap();
        let imported_key = std::fs::read_to_string(data_dir.join("encryption.key")).unwrap();

        bootstrap_encryption(&data_dir, &mut db, &mut config).unwrap();

        assert_eq!(config.servers[0].password, Some("pass".to_string()));
        assert_eq!(
            std::fs::read_to_string(data_dir.join("encryption.key")).unwrap(),
            imported_key
        );
    }

    #[test]
    fn open_db_and_config_fails_when_toml_import_fails() {
        let dir = tempfile::tempdir().unwrap();
        let toml_path = dir.path().join("weaver.toml");
        std::fs::write(&toml_path, "data_dir = [not valid toml]").unwrap();

        let error = match open_db_and_config(&toml_path) {
            Ok(_) => panic!("invalid TOML import unexpectedly succeeded"),
            Err(error) => error.to_string(),
        };

        assert!(error.contains("failed to parse TOML"));
        assert!(toml_path.exists());
    }
}
