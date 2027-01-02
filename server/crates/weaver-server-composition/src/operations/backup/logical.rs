// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use crate::operations::backup::OperationsBackupQueries;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::io::{BufRead, BufReader, BufWriter, Write};
use std::path::Path;
use weaver_server_db::persistence::store_fault::{BackupStoreFault, StoreFault};

use base64::{Engine as _, engine::general_purpose::STANDARD};
use serde::{Deserialize, Serialize};
use serde_json::{Map as JsonMap, Value as JsonValue};
use sqlx::postgres::{PgArguments, PgRow};
use sqlx::query::Query;
use sqlx::sqlite::{SqliteArguments, SqliteConnectOptions, SqliteRow};
use sqlx::{Acquire, Column, Connection, Postgres, Row, Sqlite, TypeInfo, ValueRef};

use super::catalog::{
    BACKUP_TABLE_CATALOG, BackupTableClassification, catalog_tables, export_query,
    is_engine_internal_table, is_optional_catalog_table, quote_identifier,
};
#[cfg(test)]
use crate::Database;
use crate::StateError;
use crate::persistence::encryption::{EncryptionKey, decrypt_value};
use crate::persistence::sql_runtime::{SqlConn, SqlEngine, StoreDatastore};
use crate::schema_migrations::{
    egress_quotas_v53, history_retention_v89, history_search_key_v88, networking_bandwidth_v94,
    proxy_dns_v125, proxy_resolver_v64, script_concurrency_v58, script_instances_v55,
    server_limit_v92, stored_forms_v200, unwanted_extensions_v56,
};
use weaver_server_base::security::RuntimeSecurityConfig;
use weaver_server_db::persistence::connection::Database as SqlDatabase;
use weaver_server_db::persistence::i2p::Settings as I2pSettings;
use weaver_server_disk::store::{Disk, DiskCursor, Location, OpenMode};
use weaver_server_rules_store::stop_restored_rules;

mod i2p_names;

pub const EXPORT_BATCH_SIZE: i64 = 1_000;
const BLOB_MARKER_TYPE: &str = "__weaver_type";
const BLOB_MARKER_BASE64: &str = "base64";
type NdjsonRow = Result<(usize, JsonMap<String, JsonValue>), StateError>;

struct NdjsonRows {
    reader: BufReader<DiskCursor>,
    display: String,
    line_number: usize,
    line: Vec<u8>,
    line_limit: usize,
}

impl Iterator for NdjsonRows {
    type Item = NdjsonRow;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            self.line.clear();
            let read = match read_bounded_line(&mut self.reader, &mut self.line, self.line_limit) {
                Ok(read) => read,
                Err(error) => return Some(Err(error)),
            };
            if read == 0 {
                return None;
            }
            let line_number = self.line_number;
            self.line_number += 1;
            if self.line == b"\n" {
                continue;
            }
            #[cfg_attr(
                dylint_lib = "direct_json",
                allow(direct_json, reason = "a negative zero is kept")
            )]
            let value: JsonValue = match serde_json::from_slice(&self.line) {
                Ok(value) => value,
                Err(error) => return Some(Err(db_err(error))),
            };
            let Some(object) = value.as_object().cloned() else {
                return Some(Err(StateError::from(BackupStoreFault::RowNotObject {
                    file: self.display.clone(),
                    line: line_number + 1,
                })));
            };
            return Some(Ok((line_number, object)));
        }
    }
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub struct TablePartMetadata {
    pub rows: u64,
    pub columns: Vec<String>,
    pub checksum: String,
}

pub struct LogicalBackupExport {
    pub staging: tempfile::TempDir,
    pub source_engine: SqlEngine,
    pub schema_version: i64,
    pub tables: BTreeMap<String, TablePartMetadata>,
}

pub trait OperationsBackupLogicalInternalQueries {
    #[cfg(any(test, feature = "test-support"))]
    fn export_logical_backup(&self) -> Result<LogicalBackupExport, StateError>;
    fn import_logical_backup(
        &self,
        tables_dir: &Path,
        expected: &BTreeMap<String, TablePartMetadata>,
        source_schema_version: i64,
    ) -> Result<(), StateError>;
    fn validate_backup_catalog(&self) -> Result<(), StateError>;
    fn validate_logical_backup_import(
        &self,
        expected: &BTreeMap<String, TablePartMetadata>,
    ) -> Result<(), StateError>;
}

impl OperationsBackupLogicalInternalQueries for SqlDatabase {
    #[cfg(any(test, feature = "test-support"))]
    fn export_logical_backup(&self) -> Result<LogicalBackupExport, StateError> {
        self.export_logical_backup_cancellable(super::archive::BackupCancellation::new())
    }

    fn import_logical_backup(
        &self,
        tables_dir: &Path,
        expected: &BTreeMap<String, TablePartMetadata>,
        source_schema_version: i64,
    ) -> Result<(), StateError> {
        let allow_older_catalog = source_schema_version < self.schema_version()?;
        // The key the bundle's secrets are sealed with, when this database
        // holds it: a restore sets it before it imports.
        let key = self.encryption_key().cloned();
        let datastore = self.datastore();
        match datastore {
            StoreDatastore::Sqlite { pool, .. } => {
                let tables_dir = tables_dir.to_path_buf();
                let expected = expected.clone();
                self.run_sql_blocking_local(move || async move {
                    import_sqlite(
                        pool,
                        &tables_dir,
                        &expected,
                        allow_older_catalog,
                        source_schema_version,
                        key.as_ref(),
                    )
                    .await
                })
            }
            StoreDatastore::Postgres { pool } => {
                let tables_dir = tables_dir.to_path_buf();
                let expected = expected.clone();
                self.run_sql_blocking_read(async move {
                    import_postgres(
                        pool,
                        &tables_dir,
                        &expected,
                        allow_older_catalog,
                        source_schema_version,
                        key.as_ref(),
                    )
                    .await
                })
            }
        }
    }

    #[expect(
        clippy::disallowed_methods,
        reason = "writer gate: a read-only check on the read lane, it writes nothing; Postgres has no writer gate"
    )]
    fn validate_backup_catalog(&self) -> Result<(), StateError> {
        let datastore = self.datastore();
        match datastore {
            StoreDatastore::Sqlite { pool, .. } => {
                self.run_sql_blocking_local(move || async move {
                    let mut conn = pool.acquire().await.map_err(db_err)?;
                    validate_sqlite_catalog(&mut conn).await.map(|_| ())
                })
            }
            StoreDatastore::Postgres { pool } => self.run_sql_blocking_read(async move {
                let mut conn = pool.acquire().await.map_err(db_err)?;
                validate_postgres_catalog(&mut conn).await.map(|_| ())
            }),
        }
    }

    #[expect(
        clippy::disallowed_methods,
        reason = "writer gate: a read-only check on the read lane, it writes nothing; Postgres has no writer gate"
    )]
    fn validate_logical_backup_import(
        &self,
        expected: &BTreeMap<String, TablePartMetadata>,
    ) -> Result<(), StateError> {
        let datastore = self.datastore();
        match datastore {
            StoreDatastore::Sqlite { pool, .. } => {
                let expected = expected.clone();
                self.run_sql_blocking_local(move || async move {
                    let mut conn = pool.acquire().await.map_err(db_err)?;
                    validate_sqlite_counts(&mut conn, &expected).await?;
                    let violations: i64 =
                        sqlx::query_scalar("SELECT COUNT(*) FROM pragma_foreign_key_check")
                            .fetch_one(&mut *conn)
                            .await
                            .map_err(db_err)?;
                    if violations == 0 {
                        Ok(())
                    } else {
                        Err(StateError::from(BackupStoreFault::ForeignKeys(violations)))
                    }
                })
            }
            StoreDatastore::Postgres { pool } => {
                let expected = expected.clone();
                self.run_sql_blocking_read(async move {
                    let mut conn = pool.acquire().await.map_err(db_err)?;
                    let mut tx = conn.begin().await.map_err(db_err)?;
                    validate_postgres_counts(&mut tx, &expected).await?;
                    tx.rollback().await.map_err(db_err)
                })
            }
        }
    }
}

pub trait LogicalBackupExportQueries {
    fn export_logical_backup_cancellable(
        &self,
        cancellation: super::archive::BackupCancellation,
    ) -> Result<LogicalBackupExport, StateError>;
}

impl LogicalBackupExportQueries for SqlDatabase {
    fn export_logical_backup_cancellable(
        &self,
        cancellation: super::archive::BackupCancellation,
    ) -> Result<LogicalBackupExport, StateError> {
        let staging = super::create_backup_temp_dir().map_err(db_err)?;
        let tables_dir = staging.path().join("tables");
        Disk::local()
            .create_dir_all_blocking(&Location::local(tables_dir.as_path()))
            .map_err(db_err)?;
        let schema_version = self.schema_version()?;
        let datastore = self.datastore();
        let tables = match datastore {
            StoreDatastore::Sqlite { .. } => {
                let tables_dir = tables_dir.clone();
                let path = self
                    .database_target()
                    .sqlite_path()?
                    .ok_or_else(|| StateError::from(BackupStoreFault::NoPath))?;
                self.run_sql_blocking_local(move || async move {
                    export_sqlite(&path, &tables_dir, false, &cancellation).await
                })?
            }
            StoreDatastore::Postgres { pool } => {
                let tables_dir = tables_dir.clone();
                self.run_sql_blocking_read(async move {
                    export_postgres(pool, &tables_dir, false, &cancellation).await
                })?
            }
        };
        Ok(LogicalBackupExport {
            staging,
            source_engine: self.datastore().engine(),
            schema_version,
            tables,
        })
    }
}

#[expect(
    clippy::disallowed_methods,
    reason = "writer gate: a read-only export snapshot, it writes nothing; Postgres has no writer gate"
)]
async fn export_sqlite(
    database_path: &Path,
    tables_dir: &Path,
    allow_older_catalog: bool,
    cancellation: &super::archive::BackupCancellation,
) -> Result<BTreeMap<String, TablePartMetadata>, StateError> {
    let options = SqliteConnectOptions::new()
        .filename(database_path)
        .read_only(true)
        .create_if_missing(false)
        .foreign_keys(true)
        .busy_timeout(std::time::Duration::from_secs(30));
    let mut conn = sqlx::SqliteConnection::connect_with(&options)
        .await
        .map_err(db_err)?;
    let actual = validate_sqlite_catalog_mode(&mut conn, allow_older_catalog).await?;
    sqlx::query("BEGIN")
        .execute(&mut conn)
        .await
        .map_err(db_err)?;
    let result = async {
        let mut tables =
            ordered_sqlite_tables(&mut conn, &actual, &[BackupTableClassification::Export]).await?;
        if allow_older_catalog {
            append_unclassified_tables(&mut tables, &actual)?;
        }
        let mut parts = BTreeMap::new();
        for table in tables {
            let part = export_sqlite_table(&mut conn, &table, tables_dir, cancellation).await?;
            parts.insert(table, part);
        }
        Ok::<_, StateError>(parts)
    }
    .await;
    let rollback = sqlx::query("ROLLBACK").execute(&mut conn).await;
    match (result, rollback) {
        (Err(error), _) => Err(error),
        (Ok(_), Err(error)) => Err(db_err(error)),
        (Ok(parts), Ok(_)) => Ok(parts),
    }
}

#[expect(
    clippy::disallowed_methods,
    reason = "writer gate: Postgres, no writer gate"
)]
async fn export_postgres(
    pool: sqlx::PgPool,
    tables_dir: &Path,
    allow_older_catalog: bool,
    cancellation: &super::archive::BackupCancellation,
) -> Result<BTreeMap<String, TablePartMetadata>, StateError> {
    let mut conn = pool.acquire().await.map_err(db_err)?;
    let actual = validate_postgres_catalog_mode(&mut conn, allow_older_catalog).await?;
    let mut tx = conn.begin().await.map_err(db_err)?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
    // A table held exclusively elsewhere fails the export instead of stalling it.
    sqlx::query("SET LOCAL lock_timeout = '60s'")
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
    let mut tables =
        ordered_postgres_tables(&mut tx, &actual, &[BackupTableClassification::Export]).await?;
    if allow_older_catalog {
        append_unclassified_tables(&mut tables, &actual)?;
    }
    let mut parts = BTreeMap::new();
    for table in tables {
        let part = export_postgres_table(&mut tx, &table, tables_dir, cancellation).await?;
        parts.insert(table, part);
    }
    tx.rollback().await.map_err(db_err)?;
    Ok(parts)
}

async fn validate_sqlite_catalog(
    conn: &mut sqlx::SqliteConnection,
) -> Result<BTreeSet<String>, StateError> {
    validate_sqlite_catalog_mode(conn, false).await
}

async fn validate_sqlite_catalog_mode(
    conn: &mut sqlx::SqliteConnection,
    allow_older_catalog: bool,
) -> Result<BTreeSet<String>, StateError> {
    let rows = sqlx::query("SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name")
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;
    let actual = rows
        .into_iter()
        .filter_map(|row| row.try_get::<String, _>("name").ok())
        .filter(|table| !is_engine_internal_table(table))
        .collect::<BTreeSet<_>>();
    validate_actual_tables(&actual, allow_older_catalog)?;
    Ok(actual)
}

async fn validate_postgres_catalog(
    conn: &mut sqlx::PgConnection,
) -> Result<BTreeSet<String>, StateError> {
    validate_postgres_catalog_mode(conn, false).await
}

async fn validate_postgres_catalog_mode(
    conn: &mut sqlx::PgConnection,
    allow_older_catalog: bool,
) -> Result<BTreeSet<String>, StateError> {
    let rows = sqlx::query(
        "SELECT table_name
           FROM information_schema.tables
          WHERE table_schema = current_schema()
            AND table_type = 'BASE TABLE'
          ORDER BY table_name",
    )
    .fetch_all(&mut *conn)
    .await
    .map_err(db_err)?;
    let actual = rows
        .into_iter()
        .filter_map(|row| row.try_get::<String, _>("table_name").ok())
        .collect::<BTreeSet<_>>();
    validate_actual_tables(&actual, allow_older_catalog)?;
    Ok(actual)
}

fn validate_actual_tables(
    actual: &BTreeSet<String>,
    allow_older_catalog: bool,
) -> Result<(), StateError> {
    let classified = BACKUP_TABLE_CATALOG
        .iter()
        .map(|entry| entry.table.to_string())
        .collect::<BTreeSet<_>>();
    if classified.len() != BACKUP_TABLE_CATALOG.len() {
        return Err(StateError::from(BackupStoreFault::CatalogTwice));
    }
    let unclassified = actual.difference(&classified).cloned().collect::<Vec<_>>();
    let nonexistent = classified
        .difference(actual)
        .filter(|table| !is_optional_catalog_table(table))
        .cloned()
        .collect::<Vec<_>>();
    if allow_older_catalog || (unclassified.is_empty() && nonexistent.is_empty()) {
        Ok(())
    } else {
        Err(StateError::from(BackupStoreFault::CatalogMismatch {
            unclassified,
            nonexistent,
        }))
    }
}

fn append_unclassified_tables(
    tables: &mut Vec<String>,
    actual: &BTreeSet<String>,
) -> Result<(), StateError> {
    let classified = BACKUP_TABLE_CATALOG
        .iter()
        .map(|entry| entry.table)
        .collect::<BTreeSet<_>>();
    for table in actual {
        if !classified.contains(table.as_str()) {
            if !table
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
            {
                return Err(StateError::from(BackupStoreFault::LegacyTableName));
            }
            tables.push(table.clone());
        }
    }
    Ok(())
}

fn check_export_cancellation(
    cancellation: &super::archive::BackupCancellation,
) -> Result<(), StateError> {
    if cancellation.is_cancelled() {
        Err(StateError::from(BackupStoreFault::Cancelled))
    } else {
        Ok(())
    }
}

async fn export_sqlite_table(
    conn: &mut sqlx::SqliteConnection,
    table: &str,
    tables_dir: &Path,
    cancellation: &super::archive::BackupCancellation,
) -> Result<TablePartMetadata, StateError> {
    check_export_cancellation(cancellation)?;
    let columns = sqlite_table_columns(conn, table).await?;
    let order = sqlite_row_order(conn, table).await?;
    let base = export_query(table, &columns);
    let query = format!("{base} ORDER BY {order} LIMIT ? OFFSET ?");
    let path = tables_dir.join(format!("{table}.ndjson"));
    let mut output = ExportTableWriter::new(&path)?;
    let mut offset = 0_i64;
    loop {
        check_export_cancellation(cancellation)?;
        let batch = sqlx::query(sqlx::AssertSqlSafe(query.as_str()))
            .bind(EXPORT_BATCH_SIZE)
            .bind(offset)
            .fetch_all(&mut *conn)
            .await
            .map_err(db_err)?;
        if batch.is_empty() {
            break;
        }
        offset += i64::try_from(batch.len()).map_err(db_err)?;
        for row in batch {
            output.write(encode_sqlite_row(&row)?)?;
        }
    }
    output.finish(columns)
}

async fn export_postgres_table(
    tx: &mut sqlx::Transaction<'_, Postgres>,
    table: &str,
    tables_dir: &Path,
    cancellation: &super::archive::BackupCancellation,
) -> Result<TablePartMetadata, StateError> {
    check_export_cancellation(cancellation)?;
    let columns = postgres_table_columns(tx, table).await?;
    let order = postgres_row_order(tx, table).await?;
    let base = export_query(table, &columns);
    let query = format!("{base} ORDER BY {order} LIMIT $1 OFFSET $2");
    let path = tables_dir.join(format!("{table}.ndjson"));
    let mut output = ExportTableWriter::new(&path)?;
    let mut offset = 0_i64;
    loop {
        check_export_cancellation(cancellation)?;
        let batch = sqlx::query(sqlx::AssertSqlSafe(query.as_str()))
            .bind(EXPORT_BATCH_SIZE)
            .bind(offset)
            .fetch_all(&mut **tx)
            .await
            .map_err(db_err)?;
        if batch.is_empty() {
            break;
        }
        offset += i64::try_from(batch.len()).map_err(db_err)?;
        for row in batch {
            output.write(encode_postgres_row(&row)?)?;
        }
    }
    output.finish(columns)
}

struct ExportTableWriter {
    writer: BufWriter<DiskCursor>,
    hasher: blake3::Hasher,
    line: Vec<u8>,
    rows: u64,
}

impl ExportTableWriter {
    fn new(path: &Path) -> Result<Self, StateError> {
        Ok(Self {
            writer: BufWriter::new(open(path, OpenMode::Replace)?),
            hasher: blake3::Hasher::new(),
            line: Vec::with_capacity(16 * 1024),
            rows: 0,
        })
    }

    fn write(&mut self, value: JsonValue) -> Result<(), StateError> {
        self.line.clear();
        #[cfg_attr(
            dylint_lib = "direct_json",
            allow(direct_json, reason = "a negative zero is kept")
        )]
        serde_json::to_writer(&mut self.line, &value).map_err(db_err)?;
        self.line.push(b'\n');
        self.writer.write_all(&self.line).map_err(db_err)?;
        self.hasher.update(&self.line);
        self.rows += 1;
        Ok(())
    }

    fn finish(mut self, columns: Vec<String>) -> Result<TablePartMetadata, StateError> {
        self.writer.flush().map_err(db_err)?;
        Ok(TablePartMetadata {
            rows: self.rows,
            columns,
            checksum: self.hasher.finalize().to_hex().to_string(),
        })
    }
}

// How a stored SQLite value is read.
#[derive(Clone, Copy)]
enum SqliteKind {
    Integer,
    Real,
    Blob,
    // Text, and any type the driver names otherwise.
    Text,
}

impl SqliteKind {
    fn of(name: &str) -> Self {
        match name {
            "INTEGER" => Self::Integer,
            "REAL" => Self::Real,
            "BLOB" => Self::Blob,
            _ => Self::Text,
        }
    }
}

// A PostgreSQL column type, as far as a bundle tells them apart.
#[derive(Clone, Copy)]
enum PostgresKind {
    Bool,
    Int2,
    Int4,
    Int8,
    Float4,
    Float8,
    Numeric,
    Timestamp,
    TimestampTz,
    Date,
    Json,
    Jsonb,
    Bytea,
    // Text, and any type not named here: read and written as text.
    Text,
}

impl PostgresKind {
    // The type a driver or the catalog names, in either one's spelling.
    fn of(name: &str) -> Self {
        match name.to_ascii_lowercase().as_str() {
            "bool" | "boolean" => Self::Bool,
            "int2" | "smallint" => Self::Int2,
            "int4" | "integer" => Self::Int4,
            "int8" | "bigint" => Self::Int8,
            "float4" | "real" => Self::Float4,
            "float8" | "double precision" => Self::Float8,
            "numeric" => Self::Numeric,
            "timestamp" => Self::Timestamp,
            "timestamptz" => Self::TimestampTz,
            "date" => Self::Date,
            "json" => Self::Json,
            "jsonb" => Self::Jsonb,
            "bytea" => Self::Bytea,
            _ => Self::Text,
        }
    }

    // What a value bound as text is cast with.
    const fn cast(self) -> &'static str {
        match self {
            Self::Bool => "::boolean",
            Self::Int2 => "::smallint",
            Self::Int4 => "::integer",
            Self::Int8 => "::bigint",
            Self::Float4 => "::real",
            Self::Float8 => "::double precision",
            Self::Numeric => "::numeric",
            Self::Timestamp => "::timestamp",
            Self::TimestampTz => "::timestamptz",
            Self::Date => "::date",
            Self::Json => "::json",
            Self::Jsonb => "::jsonb",
            Self::Bytea | Self::Text => "",
        }
    }
}

fn encode_sqlite_row(row: &SqliteRow) -> Result<JsonValue, StateError> {
    let mut object = JsonMap::new();
    for (index, column) in row.columns().iter().enumerate() {
        let raw = row.try_get_raw(index).map_err(db_err)?;
        let value = if raw.is_null() {
            JsonValue::Null
        } else {
            match SqliteKind::of(raw.type_info().name()) {
                SqliteKind::Integer => {
                    JsonValue::from(row.try_get::<i64, _>(index).map_err(db_err)?)
                }
                SqliteKind::Real => JsonValue::from(row.try_get::<f64, _>(index).map_err(db_err)?),
                SqliteKind::Blob => encode_blob(&row.try_get::<Vec<u8>, _>(index).map_err(db_err)?),
                SqliteKind::Text => {
                    JsonValue::String(row.try_get::<String, _>(index).map_err(db_err)?)
                }
            }
        };
        object.insert(column.name().to_string(), value);
    }
    Ok(JsonValue::Object(object))
}

fn encode_postgres_row(row: &PgRow) -> Result<JsonValue, StateError> {
    let mut object = JsonMap::new();
    for (index, column) in row.columns().iter().enumerate() {
        let raw = row.try_get_raw(index).map_err(db_err)?;
        let value = if raw.is_null() {
            JsonValue::Null
        } else {
            encode_postgres_value(row, index, PostgresKind::of(raw.type_info().name()))?
        };
        object.insert(column.name().to_string(), value);
    }
    Ok(JsonValue::Object(object))
}

fn encode_postgres_value(
    row: &PgRow,
    index: usize,
    kind: PostgresKind,
) -> Result<JsonValue, StateError> {
    Ok(match kind {
        PostgresKind::Bool => JsonValue::Bool(row.try_get(index).map_err(db_err)?),
        PostgresKind::Int2 => JsonValue::from(row.try_get::<i16, _>(index).map_err(db_err)?),
        PostgresKind::Int4 => JsonValue::from(row.try_get::<i32, _>(index).map_err(db_err)?),
        PostgresKind::Int8 => JsonValue::from(row.try_get::<i64, _>(index).map_err(db_err)?),
        PostgresKind::Float4 => {
            JsonValue::from(row.try_get::<f32, _>(index).map_err(db_err)? as f64)
        }
        PostgresKind::Float8 => JsonValue::from(row.try_get::<f64, _>(index).map_err(db_err)?),
        PostgresKind::Bytea => encode_blob(&row.try_get::<Vec<u8>, _>(index).map_err(db_err)?),
        PostgresKind::Json | PostgresKind::Jsonb => {
            row.try_get::<JsonValue, _>(index).map_err(db_err)?
        }
        PostgresKind::Numeric
        | PostgresKind::Timestamp
        | PostgresKind::TimestampTz
        | PostgresKind::Date
        | PostgresKind::Text => JsonValue::String(row.try_get::<String, _>(index).map_err(db_err)?),
    })
}

fn encode_blob(bytes: &[u8]) -> JsonValue {
    serde_json::json!({
        BLOB_MARKER_TYPE: "blob",
        BLOB_MARKER_BASE64: STANDARD.encode(bytes),
    })
}

async fn sqlite_table_columns(
    conn: &mut sqlx::SqliteConnection,
    table: &str,
) -> Result<Vec<String>, StateError> {
    let query = format!("PRAGMA table_info({})", quote_identifier(table));
    sqlx::query(sqlx::AssertSqlSafe(query.as_str()))
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?
        .into_iter()
        .map(|row| row.try_get("name").map_err(db_err))
        .collect()
}

struct SqliteImportColumn {
    name: String,
    nullable: bool,
    has_default: bool,
}

async fn sqlite_import_column_info(
    conn: &mut sqlx::SqliteConnection,
    table: &str,
) -> Result<Vec<SqliteImportColumn>, StateError> {
    let query = format!("PRAGMA table_info({})", quote_identifier(table));
    sqlx::query(sqlx::AssertSqlSafe(query.as_str()))
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?
        .into_iter()
        .map(|row| {
            Ok(SqliteImportColumn {
                name: row.try_get("name").map_err(db_err)?,
                nullable: row.try_get::<i64, _>("notnull").map_err(db_err)? == 0,
                has_default: row
                    .try_get::<Option<String>, _>("dflt_value")
                    .map_err(db_err)?
                    .is_some(),
            })
        })
        .collect()
}

async fn postgres_table_columns(
    conn: &mut sqlx::PgConnection,
    table: &str,
) -> Result<Vec<String>, StateError> {
    sqlx::query(
        "SELECT column_name FROM information_schema.columns
          WHERE table_schema = current_schema() AND table_name = $1
          ORDER BY ordinal_position",
    )
    .bind(table)
    .fetch_all(conn)
    .await
    .map_err(db_err)?
    .into_iter()
    .map(|row| row.try_get("column_name").map_err(db_err))
    .collect()
}

async fn sqlite_row_order(
    conn: &mut sqlx::SqliteConnection,
    table: &str,
) -> Result<String, StateError> {
    let query = format!("PRAGMA table_info({})", quote_identifier(table));
    let rows = sqlx::query(sqlx::AssertSqlSafe(query.as_str()))
        .fetch_all(conn)
        .await
        .map_err(db_err)?;
    let mut primary = rows
        .iter()
        .filter_map(|row| {
            let position = row.try_get::<i64, _>("pk").ok()?;
            let name = row.try_get::<String, _>("name").ok()?;
            (position > 0).then_some((position, name))
        })
        .collect::<Vec<_>>();
    primary.sort_by_key(|(position, _)| *position);
    if primary.is_empty() {
        Ok("rowid".into())
    } else {
        Ok(primary
            .into_iter()
            .map(|(_, name)| quote_identifier(&name))
            .collect::<Vec<_>>()
            .join(", "))
    }
}

async fn postgres_row_order(
    conn: &mut sqlx::PgConnection,
    table: &str,
) -> Result<String, StateError> {
    let rows = sqlx::query(
        "SELECT kcu.column_name
           FROM information_schema.table_constraints tc
           JOIN information_schema.key_column_usage kcu
             ON tc.constraint_name = kcu.constraint_name
            AND tc.table_schema = kcu.table_schema
          WHERE tc.constraint_type = 'PRIMARY KEY'
            AND tc.table_schema = current_schema()
            AND tc.table_name = $1
          ORDER BY kcu.ordinal_position",
    )
    .bind(table)
    .fetch_all(conn)
    .await
    .map_err(db_err)?;
    let columns = rows
        .into_iter()
        .filter_map(|row| row.try_get::<String, _>("column_name").ok())
        .collect::<Vec<_>>();
    if columns.is_empty() {
        Ok("ctid".into())
    } else {
        Ok(columns
            .iter()
            .map(|column| quote_identifier(column))
            .collect::<Vec<_>>()
            .join(", "))
    }
}

async fn ordered_sqlite_tables(
    conn: &mut sqlx::SqliteConnection,
    actual: &BTreeSet<String>,
    classes: &[BackupTableClassification],
) -> Result<Vec<String>, StateError> {
    let wanted = catalog_tables(classes)
        .intersection(actual)
        .cloned()
        .collect::<BTreeSet<_>>();
    let mut dependencies = Vec::new();
    for table in &wanted {
        let query = format!("PRAGMA foreign_key_list({})", quote_identifier(table));
        for row in sqlx::query(sqlx::AssertSqlSafe(query.as_str()))
            .fetch_all(&mut *conn)
            .await
            .map_err(db_err)?
        {
            let parent: String = row.try_get("table").map_err(db_err)?;
            if wanted.contains(&parent) && parent != *table {
                dependencies.push((parent, table.clone()));
            }
        }
    }
    topological_order(wanted, dependencies)
}

async fn ordered_postgres_tables(
    executor: &mut sqlx::PgConnection,
    actual: &BTreeSet<String>,
    classes: &[BackupTableClassification],
) -> Result<Vec<String>, StateError> {
    let wanted = catalog_tables(classes)
        .intersection(actual)
        .cloned()
        .collect::<BTreeSet<_>>();
    let rows = sqlx::query(
        "SELECT child.relname AS child, parent.relname AS parent
           FROM pg_constraint con
           JOIN pg_class child ON child.oid = con.conrelid
           JOIN pg_namespace child_namespace ON child_namespace.oid = child.relnamespace
           JOIN pg_class parent ON parent.oid = con.confrelid
           JOIN pg_namespace parent_namespace ON parent_namespace.oid = parent.relnamespace
          WHERE con.contype = 'f'
            AND child_namespace.nspname = current_schema()
            AND parent_namespace.nspname = current_schema()",
    )
    .fetch_all(executor)
    .await
    .map_err(db_err)?;
    let dependencies = rows
        .into_iter()
        .filter_map(|row| {
            let parent = row.try_get::<String, _>("parent").ok()?;
            let child = row.try_get::<String, _>("child").ok()?;
            (parent != child && wanted.contains(&parent) && wanted.contains(&child))
                .then_some((parent, child))
        })
        .collect();
    topological_order(wanted, dependencies)
}

fn topological_order(
    tables: BTreeSet<String>,
    dependencies: Vec<(String, String)>,
) -> Result<Vec<String>, StateError> {
    let mut incoming = tables
        .iter()
        .map(|table| (table.clone(), 0_usize))
        .collect::<BTreeMap<_, _>>();
    let mut outgoing = tables
        .iter()
        .map(|table| (table.clone(), BTreeSet::new()))
        .collect::<BTreeMap<_, _>>();
    for (parent, child) in dependencies {
        if outgoing
            .get_mut(&parent)
            .is_some_and(|set| set.insert(child.clone()))
        {
            *incoming.get_mut(&child).expect("catalog child") += 1;
        }
    }
    let mut ready = incoming
        .iter()
        .filter_map(|(table, count)| (*count == 0).then_some(table.clone()))
        .collect::<VecDeque<_>>();
    let mut ordered = Vec::new();
    while let Some(table) = ready.pop_front() {
        ordered.push(table.clone());
        for child in outgoing.get(&table).cloned().unwrap_or_default() {
            let count = incoming.get_mut(&child).expect("catalog child");
            *count -= 1;
            if *count == 0 {
                let position = ready
                    .iter()
                    .position(|candidate| candidate > &child)
                    .unwrap_or(ready.len());
                ready.insert(position, child);
            }
        }
    }
    if ordered.len() == tables.len() {
        Ok(ordered)
    } else {
        Err(StateError::from(BackupStoreFault::CatalogCycle))
    }
}

// Import is intentionally in this module so export and restore share the same
// typed row contract.
#[expect(
    clippy::disallowed_methods,
    reason = "writer gate: backup import on the live database, outside the gate by ruling, idle at the time"
)]
async fn import_sqlite(
    pool: sqlx::SqlitePool,
    tables_dir: &Path,
    expected: &BTreeMap<String, TablePartMetadata>,
    allow_older_catalog: bool,
    source_schema_version: i64,
    key: Option<&EncryptionKey>,
) -> Result<(), StateError> {
    let mut conn = pool.acquire().await.map_err(db_err)?;
    let actual = validate_sqlite_catalog(&mut conn).await?;
    let clear = ordered_sqlite_tables(
        &mut conn,
        &actual,
        &[
            BackupTableClassification::Export,
            BackupTableClassification::ResetOnRestore,
            BackupTableClassification::Rebuild,
        ],
    )
    .await?;
    let export =
        ordered_sqlite_tables(&mut conn, &actual, &[BackupTableClassification::Export]).await?;
    let import = import_table_order(expected, &export, allow_older_catalog)?;
    let restored = restored_tables(expected, &import);
    sqlx::query("BEGIN IMMEDIATE")
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
    let result = async {
        sqlx::query("PRAGMA defer_foreign_keys = ON")
            .execute(&mut *conn)
            .await
            .map_err(db_err)?;
        for table in clear.iter().rev() {
            let query = format!("DELETE FROM {}", quote_identifier(table));
            sqlx::query(sqlx::AssertSqlSafe(query.as_str()))
                .execute(&mut *conn)
                .await
                .map_err(db_err)?;
        }
        for table in &import {
            import_sqlite_table(
                &mut conn,
                table,
                &tables_dir.join(format!("{table}.ndjson")),
                expected.get(table).expect("validated import table"),
                allow_older_catalog,
                source_schema_version,
            )
            .await?;
        }
        sqlx::query("INSERT INTO script_output_state (singleton, next_seq) VALUES (1, 0)")
            .execute(&mut *conn)
            .await
            .map_err(db_err)?;
        if source_schema_version < EGRESS_CATALOG_SCHEMA_VERSION
            && !expected.contains_key("egress_interfaces")
        {
            sqlx::query(SYSTEM_EGRESS_SEED)
                .execute(&mut *conn)
                .await
                .map_err(db_err)?;
        }
        let system_egress: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM egress_interfaces WHERE id = 0")
                .fetch_one(&mut *conn)
                .await
                .map_err(db_err)?;
        if system_egress != 1 {
            return Err(StateError::from(BackupStoreFault::NoSystemEgress));
        }
        repair_sqlite_sequences(&mut conn).await?;
        let violations: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM pragma_foreign_key_check")
            .fetch_one(&mut *conn)
            .await
            .map_err(db_err)?;
        if violations != 0 {
            return Err(StateError::from(BackupStoreFault::ForeignKeys(violations)));
        }
        validate_sqlite_counts(&mut conn, &restored).await?;
        restore_i2p_settings(&mut SqlConn::Sqlite(&mut conn)).await?;
        stop_restored_rules(&mut SqlConn::Sqlite(&mut conn)).await?;
        move_older_bandwidth_cap(
            &mut SqlConn::Sqlite(&mut conn),
            source_schema_version,
            expected,
        )
        .await?;
        move_older_script_wiring(
            &mut SqlConn::Sqlite(&mut conn),
            source_schema_version,
            expected,
        )
        .await?;
        fill_older_unwanted_extensions(&mut SqlConn::Sqlite(&mut conn), source_schema_version)
            .await?;
        name_older_proxy_resolvers(&mut SqlConn::Sqlite(&mut conn), source_schema_version).await?;
        spell_out_older_proxy_dns(&mut SqlConn::Sqlite(&mut conn), source_schema_version).await?;
        store_proxies_as_saved(&mut SqlConn::Sqlite(&mut conn), key).await?;
        store_dns_as_saved(&mut SqlConn::Sqlite(&mut conn)).await?;
        move_older_bandwidth_limits(&mut SqlConn::Sqlite(&mut conn), source_schema_version).await?;
        name_older_history_releases(&mut SqlConn::Sqlite(&mut conn), source_schema_version).await?;
        trim_older_server_list(&mut SqlConn::Sqlite(&mut conn), source_schema_version).await?;
        store_older_values_in_one_form(&mut SqlConn::Sqlite(&mut conn), source_schema_version).await
    }
    .await;
    match result {
        Ok(()) => sqlx::query("COMMIT")
            .execute(&mut *conn)
            .await
            .map(|_| ())
            .map_err(db_err),
        Err(error) => {
            let _ = sqlx::query("ROLLBACK").execute(&mut *conn).await;
            Err(error)
        }
    }
}

#[expect(
    clippy::disallowed_methods,
    reason = "writer gate: Postgres, no writer gate"
)]
async fn import_postgres(
    pool: sqlx::PgPool,
    tables_dir: &Path,
    expected: &BTreeMap<String, TablePartMetadata>,
    allow_older_catalog: bool,
    source_schema_version: i64,
    key: Option<&EncryptionKey>,
) -> Result<(), StateError> {
    let mut conn = pool.acquire().await.map_err(db_err)?;
    let actual = validate_postgres_catalog(&mut conn).await?;
    let mut tx = conn.begin().await.map_err(db_err)?;
    let clear = ordered_postgres_tables(
        &mut tx,
        &actual,
        &[
            BackupTableClassification::Export,
            BackupTableClassification::ResetOnRestore,
            BackupTableClassification::Rebuild,
        ],
    )
    .await?;
    let export =
        ordered_postgres_tables(&mut tx, &actual, &[BackupTableClassification::Export]).await?;
    let import = import_table_order(expected, &export, allow_older_catalog)?;
    let restored = restored_tables(expected, &import);
    for table in clear.iter().rev() {
        let query = format!("DELETE FROM {}", quote_identifier(table));
        sqlx::query(sqlx::AssertSqlSafe(query.as_str()))
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
    }
    for table in &import {
        import_postgres_table(
            &mut tx,
            table,
            &tables_dir.join(format!("{table}.ndjson")),
            expected.get(table).expect("validated import table"),
            allow_older_catalog,
            source_schema_version,
        )
        .await?;
    }
    sqlx::query("INSERT INTO script_output_state (singleton, next_seq) VALUES (1, 0)")
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
    if source_schema_version < EGRESS_CATALOG_SCHEMA_VERSION
        && !expected.contains_key("egress_interfaces")
    {
        sqlx::query(SYSTEM_EGRESS_SEED)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
    }
    let system_egress: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM egress_interfaces WHERE id = 0")
            .fetch_one(&mut *tx)
            .await
            .map_err(db_err)?;
    if system_egress != 1 {
        return Err(StateError::from(BackupStoreFault::NoSystemEgress));
    }
    validate_postgres_counts(&mut tx, &restored).await?;
    restore_i2p_settings(&mut SqlConn::Postgres(&mut tx)).await?;
    stop_restored_rules(&mut SqlConn::Postgres(&mut tx)).await?;
    repair_postgres_sequences(&mut tx).await?;
    move_older_bandwidth_cap(
        &mut SqlConn::Postgres(&mut tx),
        source_schema_version,
        expected,
    )
    .await?;
    move_older_script_wiring(
        &mut SqlConn::Postgres(&mut tx),
        source_schema_version,
        expected,
    )
    .await?;
    fill_older_unwanted_extensions(&mut SqlConn::Postgres(&mut tx), source_schema_version).await?;
    name_older_proxy_resolvers(&mut SqlConn::Postgres(&mut tx), source_schema_version).await?;
    spell_out_older_proxy_dns(&mut SqlConn::Postgres(&mut tx), source_schema_version).await?;
    store_proxies_as_saved(&mut SqlConn::Postgres(&mut tx), key).await?;
    store_dns_as_saved(&mut SqlConn::Postgres(&mut tx)).await?;
    move_older_bandwidth_limits(&mut SqlConn::Postgres(&mut tx), source_schema_version).await?;
    name_older_history_releases(&mut SqlConn::Postgres(&mut tx), source_schema_version).await?;
    trim_older_server_list(&mut SqlConn::Postgres(&mut tx), source_schema_version).await?;
    store_older_values_in_one_form(&mut SqlConn::Postgres(&mut tx), source_schema_version).await?;
    tx.commit().await.map_err(db_err)
}

async fn restore_i2p_settings(conn: &mut SqlConn<'_>) -> Result<(), StateError> {
    // Validate the original pair before removing it. A matching route key
    // (e.g. System) does not establish ownership of the source host's IP.
    // Clearing only the binding could silently opt the new host into discovery.
    I2pSettings::validate_restored(conn).await?;
    conn.execute(
        "UPDATE i2p_router_settings SET public_route = NULL, public_endpoint = NULL, relaying = 0
         WHERE id = 1 AND public_endpoint IS NOT NULL",
        &[],
    )
    .await?;
    Ok(())
}

// A bundle written before egresses kept download quotas can carry the
// bandwidth cap they replaced. No migration runs over a restore, so the cap
// is moved onto the System egress here, in the columns its quota is kept in
// now.
async fn move_older_bandwidth_cap(
    conn: &mut SqlConn<'_>,
    source_schema_version: i64,
    expected: &BTreeMap<String, TablePartMetadata>,
) -> Result<(), StateError> {
    if source_schema_version >= egress_quotas_v53::SCHEMA_VERSION
        || expected.contains_key("egress_download_usage")
    {
        return Ok(());
    }
    networking_bandwidth_v94::move_older_cap(conn).await
}

// A bundle written before there were script instances carries the wiring
// they replaced. No migration runs over a restore, so the step that moves
// that wiring across on an upgrade is run here instead.
async fn move_older_script_wiring(
    conn: &mut SqlConn<'_>,
    source_schema_version: i64,
    expected: &BTreeMap<String, TablePartMetadata>,
) -> Result<(), StateError> {
    if source_schema_version >= script_instances_v55::SCHEMA_VERSION
        || expected.contains_key(script_instances_v55::INSTANCES_TABLE)
    {
        return Ok(());
    }
    script_instances_v55::move_script_wiring_to_instances(conn).await
}

// A bundle written before builds shipped a default unwanted extension list
// can carry the empty list that turned the check off. No migration runs over
// a restore, so the step that fills it on an upgrade is run here instead.
async fn fill_older_unwanted_extensions(
    conn: &mut SqlConn<'_>,
    source_schema_version: i64,
) -> Result<(), StateError> {
    if source_schema_version < unwanted_extensions_v56::SCHEMA_VERSION {
        unwanted_extensions_v56::fill_default_unwanted_extensions(conn).await?;
    }
    // A bundle written before one concurrency setting bounded every script
    // can carry a value chosen for the narrower meaning, raised here as an
    // upgrade raises it.
    if source_schema_version < script_concurrency_v58::SCHEMA_VERSION {
        script_concurrency_v58::raise_script_concurrency(conn).await?;
    }
    Ok(())
}

// A bundle written before a proxy named its resolver carries profiles that
// cannot be read without one. No migration runs over a restore, so the step
// that names it on an upgrade is run here instead.
async fn name_older_proxy_resolvers(
    conn: &mut SqlConn<'_>,
    source_schema_version: i64,
) -> Result<(), StateError> {
    if source_schema_version < proxy_resolver_v64::SCHEMA_VERSION {
        proxy_resolver_v64::name_proxy_resolvers(conn).await?;
    }
    Ok(())
}

// A bundle written before DNS profiles carries proxies that name a resolver
// instead, and routes that name no profile. The step an upgrade runs turns
// them into lists and profiles here too. It runs after the resolver is
// named, so a bundle from before either gets both.
async fn spell_out_older_proxy_dns(
    conn: &mut SqlConn<'_>,
    source_schema_version: i64,
) -> Result<(), StateError> {
    if source_schema_version < proxy_dns_v125::SCHEMA_VERSION {
        proxy_dns_v125::dns_profiles_from_proxies(conn).await?;
    }
    Ok(())
}

// A restored proxy is one a save would take, stored as a save stores it. A
// restore checks no row the way a save does, so a bundle holding a proxy no
// save would take, such as a proxy other than WireGuard that lists DNS
// servers, is refused whole, with what a save of that proxy says.
//
// A bundle seals each proxy's secrets with the key it carries, which a
// restore sets on the database before it imports. With them in hand the
// proxy is judged whole, keys included. A row whose secrets cannot be
// opened is judged on its own settings only; the restore refuses a bundle
// whose secrets do not match its key when it checks every sealed value.
async fn store_proxies_as_saved(
    conn: &mut SqlConn<'_>,
    key: Option<&EncryptionKey>,
) -> Result<(), StateError> {
    let rows = conn
        .fetch_all(
            "SELECT id, config, password FROM proxy_profiles ORDER BY id",
            &[],
        )
        .await?;
    for row in rows {
        let unreadable = |error| StateError::from(BackupStoreFault::ProxyUnreadable(error));
        let mut profile: crate::proxies::ProxyProfile =
            weaver_json::from_str(&row.text("config")?).map_err(unreadable)?;
        let secrets = match (row.opt_text("password")?, key) {
            (None, _) => Some(crate::proxies::ProxySecrets::default()),
            (Some(sealed), Some(key)) => decrypt_value(key, &sealed)
                .ok()
                .and_then(|plain| weaver_json::from_str(&plain).ok()),
            (Some(_), None) => None,
        };
        match secrets {
            Some(secrets) => {
                profile.secrets = secrets;
                profile.validate()?;
            }
            None => profile.validate_config()?,
        }
    }
    Ok(())
}

// The DNS lists, profiles and route choices a bundle brings are ones saves
// would take. A bundle holding a list no save would take, such as eleven
// servers or a plain one after an encrypted one, a profile naming a list
// that is not there, or a route on a profile that is not there or cannot
// answer on it, is refused whole. A bundle from before profiles restores
// every route on the System profile, unless its proxies named their DNS.
async fn store_dns_as_saved(conn: &mut SqlConn<'_>) -> Result<(), StateError> {
    crate::proxies::validate_restored_dns(conn).await
}

// A bundle written before bandwidth limits were kept in networking carries
// the global limit as a setting and spells no limit as zero. No migration
// runs over a restore, so the step that moves them on an upgrade is run here
// instead.
async fn move_older_bandwidth_limits(
    conn: &mut SqlConn<'_>,
    source_schema_version: i64,
) -> Result<(), StateError> {
    if source_schema_version < networking_bandwidth_v94::SCHEMA_VERSION {
        networking_bandwidth_v94::move_bandwidth_to_networking(conn).await?;
    }
    Ok(())
}

// A bundle written before a history row stored its full release name and
// search key restores rows without them. No migration runs over a restore, so
// the step that fills them on an upgrade is run here instead.
async fn name_older_history_releases(
    conn: &mut SqlConn<'_>,
    source_schema_version: i64,
) -> Result<(), StateError> {
    if source_schema_version < history_search_key_v88::SCHEMA_VERSION {
        history_search_key_v88::fill_history_search_columns(
            conn,
            history_search_key_v88::HistoryAttributesAt::AttributeRows,
        )
        .await?;
    }
    // A bundle written before history was pruned by age restores history
    // that was never pruned, which keeps all of it as an upgrade does.
    if source_schema_version < history_retention_v89::SCHEMA_VERSION {
        history_retention_v89::seed_history_retention(conn).await?;
    }
    Ok(())
}

// A row of a bundle, in the columns this schema keeps it in, with nothing that
// holds only on the machine it came from. Column
// lists are mapped by the same rule, as rows of nulls.
fn upgrade_older_row(
    table: &str,
    source_schema_version: i64,
    row: &mut JsonMap<String, JsonValue>,
) {
    if table == "egress_interfaces"
        && source_schema_version < networking_bandwidth_v94::SCHEMA_VERSION
    {
        networking_bandwidth_v94::upgrade_egress_row(row);
    }
    if table == "job_history"
        && source_schema_version < stored_forms_v200::SCHEMA_VERSION
        && let Some(class) = row.remove("failure_kind")
    {
        // The column's older name. The step below stores the cause of it.
        row.insert("failure_cause".to_string(), class);
    }
    // Where a folder led is a fact of the machine the bundle was written on.
    if table == "job_history"
        && let Some(resolved) = row.get_mut("completed_files_resolved")
    {
        *resolved = JsonValue::Null;
    }
}

fn upgrade_older_columns(
    table: &str,
    source_schema_version: i64,
    columns: &[String],
) -> Vec<String> {
    let mut row = columns
        .iter()
        .map(|column| (column.clone(), JsonValue::Null))
        .collect::<JsonMap<_, _>>();
    upgrade_older_row(table, source_schema_version, &mut row);
    row.into_iter().map(|(column, _)| column).collect()
}

// A bundle written before the server limit was enforced on what is stored
// can carry more servers than Weaver takes. No migration runs over a
// restore, so the step that trims the list once on an upgrade is run here
// instead.
async fn trim_older_server_list(
    conn: &mut SqlConn<'_>,
    source_schema_version: i64,
) -> Result<(), StateError> {
    if source_schema_version < server_limit_v92::SCHEMA_VERSION {
        server_limit_v92::trim_servers_to_limit(conn).await?;
    }
    Ok(())
}

// A bundle written before schema 200 can carry the older forms of the values
// that migration rewrites. No migration runs over a restore, so the
// step that rewrites them on an upgrade is run here instead.
async fn store_older_values_in_one_form(
    conn: &mut SqlConn<'_>,
    source_schema_version: i64,
) -> Result<(), StateError> {
    if source_schema_version < stored_forms_v200::SCHEMA_VERSION {
        stored_forms_v200::store_one_form(conn, jiff::Timestamp::now().as_second()).await?;
    }
    Ok(())
}

const EGRESS_CATALOG_SCHEMA_VERSION: i64 = 53;
const SYSTEM_EGRESS_SEED: &str = "INSERT INTO egress_interfaces (id, name, binding_kind, binding_value, enabled, created_at, updated_at) VALUES (0, 'System', 'system', NULL, TRUE, 0, 0)";

// Chooses the tables to restore, in dependency order. A bundle from the
// current schema must carry exactly the export catalog. A bundle from an older
// schema restores the tables both sides know: tables it predates stay empty,
// and tables retired since it was written are left out.
fn import_table_order(
    expected: &BTreeMap<String, TablePartMetadata>,
    export: &[String],
    older_source: bool,
) -> Result<Vec<String>, StateError> {
    if older_source {
        return Ok(export
            .iter()
            .filter(|table| {
                expected
                    .get(*table)
                    .is_some_and(|source| !left_for_older_shape(table, source))
            })
            .cloned()
            .collect());
    }
    validate_manifest_tables(expected, export)?;
    Ok(export.to_vec())
}

fn restored_tables(
    expected: &BTreeMap<String, TablePartMetadata>,
    import: &[String],
) -> BTreeMap<String, TablePartMetadata> {
    import
        .iter()
        .filter_map(|table| Some((table.clone(), expected.get(table)?.clone())))
        .collect()
}

fn validate_manifest_tables(
    expected: &BTreeMap<String, TablePartMetadata>,
    export: &[String],
) -> Result<(), StateError> {
    let expected = expected.keys().cloned().collect::<BTreeSet<_>>();
    let actual = export.iter().cloned().collect::<BTreeSet<_>>();
    let missing = actual.difference(&expected).cloned().collect::<Vec<_>>();
    let unexpected = expected.difference(&actual).cloned().collect::<Vec<_>>();
    if unexpected.is_empty() && missing.is_empty() {
        return Ok(());
    }
    Err(StateError::from(BackupStoreFault::TableSet {
        missing,
        unexpected,
    }))
}

#[expect(
    clippy::disallowed_methods,
    reason = "writer gate: backup import on the live database, outside the gate by ruling, idle at the time"
)]
async fn import_sqlite_table(
    conn: &mut sqlx::SqliteConnection,
    table: &str,
    path: &Path,
    source: &TablePartMetadata,
    allow_older_catalog: bool,
    source_schema_version: i64,
) -> Result<(), StateError> {
    if table == "i2p_name" {
        return i2p_names::restore(&mut SqlConn::Sqlite(conn), path, source).await;
    }
    let source_columns = upgrade_older_columns(table, source_schema_version, &source.columns);
    let target_columns = sqlite_import_column_info(conn, table).await?;
    let target = target_columns
        .iter()
        .map(|column| column.name.clone())
        .collect::<BTreeSet<_>>();
    let history_nzbs = carries_history_nzbs(table, source);
    let carried = carried_attribute_column(table, source);
    let unknown = source_columns
        .iter()
        .filter(|column| !target.contains(*column))
        .filter(|column| !(history_nzbs && column.as_str() == HISTORY_NZB_COLUMN))
        .filter(|column| carried != Some(column.as_str()))
        .cloned()
        .collect::<Vec<_>>();
    if !unknown.is_empty() {
        return Err(StateError::from(BackupStoreFault::UnsupportedColumns {
            table: table.to_owned(),
            columns: unknown,
        }));
    }
    let source_columns = source_columns.iter().collect::<BTreeSet<_>>();
    let missing = target_columns
        .iter()
        .filter(|column| !source_columns.contains(&column.name))
        .filter(|column| !allow_older_catalog || (!column.nullable && !column.has_default))
        .map(|column| column.name.clone())
        .collect::<Vec<_>>();
    if !missing.is_empty() {
        return Err(StateError::from(BackupStoreFault::MissingColumns {
            table: table.to_owned(),
            columns: missing,
        }));
    }
    for row in read_ndjson_rows(path)? {
        let (line_number, mut object) = row?;
        upgrade_older_row(table, source_schema_version, &mut object);
        let columns = object
            .keys()
            .filter(|column| target.contains(*column))
            .cloned()
            .collect::<Vec<_>>();
        if columns.is_empty() {
            continue;
        }
        let query = format!(
            "INSERT INTO {} ({}) VALUES ({})",
            quote_identifier(table),
            columns
                .iter()
                .map(|column| quote_identifier(column))
                .collect::<Vec<_>>()
                .join(", "),
            std::iter::repeat_n("?", columns.len())
                .collect::<Vec<_>>()
                .join(", ")
        );
        let mut query: Query<'_, Sqlite, SqliteArguments> =
            sqlx::query(sqlx::AssertSqlSafe(query.as_str()));
        for column in &columns {
            query = bind_sqlite_value(query, object.get(column).unwrap_or(&JsonValue::Null))?;
        }
        query.execute(&mut *conn).await.map_err(|error| {
            StateError::from(BackupStoreFault::RowNotImported {
                table: table.to_owned(),
                line: line_number + 1,
                error,
            })
        })?;
        if let Some(column) = carried {
            for (sql, args) in carried_attribute_statements(
                table,
                column,
                &object,
                crate::persistence::sql_runtime::SqlEngine::Sqlite,
            )? {
                SqlConn::Sqlite(&mut *conn).execute(&sql, &args).await?;
            }
        }
        if let Some(nzb) = history_nzbs.then(|| history_nzb(&object)).flatten() {
            let query = sqlx::query("INSERT INTO job_nzbs (job_id, nzb_zstd) VALUES (?, ?)");
            let query = bind_sqlite_value(query, object.get("job_id").unwrap_or(&JsonValue::Null))?;
            bind_sqlite_value(query, nzb)?
                .execute(&mut *conn)
                .await
                .map_err(|error| {
                    StateError::from(BackupStoreFault::NzbNotImported {
                        table: table.to_owned(),
                        line: line_number + 1,
                        error,
                    })
                })?;
        }
    }
    Ok(())
}

// A bundle written before a finished job's stored NZB had a table of its own
// carries it on the history row; it is restored to `job_nzbs`.
const HISTORY_NZB_COLUMN: &str = "nzb_zstd";

fn carries_history_nzbs(table: &str, source: &TablePartMetadata) -> bool {
    table == "job_history"
        && source
            .columns
            .iter()
            .any(|column| column == HISTORY_NZB_COLUMN)
}

fn history_nzb(object: &serde_json::Map<String, JsonValue>) -> Option<&JsonValue> {
    object
        .get(HISTORY_NZB_COLUMN)
        .filter(|value| !value.is_null())
}

// A bundle written before a job's, a feed's, a rule's or a duplicate
// candidate's attributes had rows
// of their own carries them as a JSON list on the owner's row: the column
// of `table` that holds it, when the bundle's rows have it. Each row's list
// is restored to the rows the migrations that moved them write.
fn carried_attribute_column(table: &str, source: &TablePartMetadata) -> Option<&'static str> {
    let column = match table {
        "active_jobs" | "torrents" | "job_history" | "rss_rules" => "metadata",
        "rss_feeds" => "default_metadata",
        "semantic_duplicate_candidates" => "source_metadata_json",
        _ => return None,
    };
    source
        .columns
        .iter()
        .any(|name| name == column)
        .then_some(column)
}

// A bundle written before migration 159 holds the public pairs of each
// finished job, once each, in a table of another shape; the history rows'
// own lists give every pair, so that table is not restored.
fn left_for_older_shape(table: &str, source: &TablePartMetadata) -> bool {
    table == "job_history_attributes" && !source.columns.iter().any(|name| name == "position")
}

// The statements that write the attribute rows of `object`, a row of
// `table` read from a bundle, from its list in `column`, as the migrations
// carry one: its readable pairs, and text that is not a list as none.
fn carried_attribute_statements(
    table: &str,
    column: &str,
    object: &JsonMap<String, JsonValue>,
    engine: crate::persistence::sql_runtime::SqlEngine,
) -> Result<Vec<(String, Vec<crate::persistence::sql_runtime::SqlArg>)>, StateError> {
    use crate::persistence::sql_runtime::{SqlArg, max_rows_for_engine};
    let Some(JsonValue::String(text)) = object.get(column) else {
        return Ok(Vec::new());
    };
    let owner_column = match table {
        "rss_feeds" | "rss_rules" => "id",
        _ => "job_id",
    };
    let owner = object
        .get(owner_column)
        .and_then(JsonValue::as_i64)
        .ok_or_else(|| {
            StateError::from(BackupStoreFault::NoOwner {
                table: table.to_owned(),
                column: owner_column,
            })
        })?;
    let Some(list) =
        weaver_server_migrations::schema_migrations::attribute_lists::readable_pairs(text)
    else {
        tracing::warn!(
            table,
            owner,
            "a restored row's attributes do not read; it keeps none"
        );
        return Ok(Vec::new());
    };
    // Each target's rows, as the values each row binds.
    let mut targets: Vec<(&str, &str, Vec<Vec<SqlArg>>)> = Vec::new();
    match table {
        "active_jobs" | "torrents" => {
            let (rows, names) = weaver_server_jobs::jobs::attribute_store::stored_rows(&list);
            targets.push((
                "job_attributes",
                "job_id, position, key, value",
                rows.into_iter()
                    .map(|(position, key, value)| {
                        vec![
                            SqlArg::I64(owner),
                            SqlArg::I64(position),
                            SqlArg::Text(key.to_string()),
                            SqlArg::Text(value.to_string()),
                        ]
                    })
                    .collect(),
            ));
            targets.push((
                "job_full_file_names",
                "job_id, position, name, full_name",
                names
                    .into_iter()
                    .enumerate()
                    .map(|(position, entry)| {
                        vec![
                            SqlArg::I64(owner),
                            SqlArg::I64(position as i64),
                            SqlArg::Text(entry.name),
                            SqlArg::Text(entry.full_name),
                        ]
                    })
                    .collect(),
            ));
        }
        "job_history" => {
            let completed_at = object
                .get("completed_at")
                .and_then(JsonValue::as_i64)
                .unwrap_or(0);
            targets.push((
                "job_history_attributes",
                "job_id, position, key, value, public, completed_at",
                list.iter()
                    .enumerate()
                    .map(|(position, (key, value))| {
                        vec![
                            SqlArg::I64(owner),
                            SqlArg::I64(position as i64),
                            SqlArg::Text(key.clone()),
                            SqlArg::Text(value.clone()),
                            SqlArg::I64(i64::from(
                                crate::history::is_public_history_attribute_key(key),
                            )),
                            SqlArg::I64(completed_at),
                        ]
                    })
                    .collect(),
            ));
        }
        "rss_feeds" | "rss_rules" | "semantic_duplicate_candidates" => {
            let (target, columns) = match table {
                "rss_feeds" => ("rss_feed_attributes", "feed_id, position, key, value"),
                "rss_rules" => ("rss_rule_attributes", "rule_id, position, key, value"),
                _ => (
                    "semantic_duplicate_candidate_attributes",
                    "job_id, position, key, value",
                ),
            };
            targets.push((
                target,
                columns,
                list.iter()
                    .enumerate()
                    .map(|(position, (key, value))| {
                        vec![
                            SqlArg::I64(owner),
                            SqlArg::I64(position as i64),
                            SqlArg::Text(key.clone()),
                            SqlArg::Text(value.clone()),
                        ]
                    })
                    .collect(),
            ));
        }
        _ => {}
    }
    let mut statements = Vec::new();
    for (target, columns, rows) in targets {
        let Some(width) = rows.first().map(Vec::len) else {
            continue;
        };
        let row = format!("({})", vec!["{}"; width].join(", "));
        for chunk in rows.chunks(max_rows_for_engine(engine, width)) {
            let values = vec![row.as_str(); chunk.len()].join(", ");
            statements.push((
                format!("INSERT INTO {target} ({columns}) VALUES {values}"),
                chunk.iter().flatten().cloned().collect(),
            ));
        }
    }
    Ok(statements)
}

#[expect(
    clippy::disallowed_methods,
    reason = "writer gate: Postgres, no writer gate"
)]
async fn import_postgres_table(
    tx: &mut sqlx::Transaction<'_, Postgres>,
    table: &str,
    path: &Path,
    source: &TablePartMetadata,
    allow_older_catalog: bool,
    source_schema_version: i64,
) -> Result<(), StateError> {
    if table == "i2p_name" {
        return i2p_names::restore(&mut SqlConn::Postgres(tx), path, source).await;
    }
    let source_columns = upgrade_older_columns(table, source_schema_version, &source.columns);
    let target = postgres_column_info(tx, table).await?;
    let target_names = target
        .iter()
        .map(|column| column.name.as_str())
        .collect::<BTreeSet<_>>();
    let history_nzbs = carries_history_nzbs(table, source);
    let carried = carried_attribute_column(table, source);
    let unknown = source_columns
        .iter()
        .filter(|column| !target_names.contains(column.as_str()))
        .filter(|column| !(history_nzbs && column.as_str() == HISTORY_NZB_COLUMN))
        .filter(|column| carried != Some(column.as_str()))
        .cloned()
        .collect::<Vec<_>>();
    if !unknown.is_empty() {
        return Err(StateError::from(BackupStoreFault::UnsupportedColumns {
            table: table.to_owned(),
            columns: unknown,
        }));
    }
    let source_columns = source_columns
        .iter()
        .map(String::as_str)
        .collect::<BTreeSet<_>>();
    let missing = target
        .iter()
        .filter(|column| !source_columns.contains(column.name.as_str()))
        .filter(|column| !allow_older_catalog || (!column.nullable && !column.has_default))
        .map(|column| column.name.clone())
        .collect::<Vec<_>>();
    if !missing.is_empty() {
        return Err(StateError::from(BackupStoreFault::MissingColumns {
            table: table.to_owned(),
            columns: missing,
        }));
    }
    for row in read_ndjson_rows(path)? {
        let (line_number, mut object) = row?;
        upgrade_older_row(table, source_schema_version, &mut object);
        let columns = target
            .iter()
            .filter(|column| object.contains_key(&column.name))
            .collect::<Vec<_>>();
        if columns.is_empty() {
            continue;
        }
        let query = format!(
            "INSERT INTO {} ({}) VALUES ({})",
            quote_identifier(table),
            columns
                .iter()
                .map(|column| quote_identifier(&column.name))
                .collect::<Vec<_>>()
                .join(", "),
            columns
                .iter()
                .enumerate()
                .map(|(index, column)| format!("${}{}", index + 1, column.kind.cast()))
                .collect::<Vec<_>>()
                .join(", ")
        );
        let mut query: Query<'_, Postgres, PgArguments> =
            sqlx::query(sqlx::AssertSqlSafe(query.as_str()));
        for column in columns {
            query = bind_postgres_value(
                query,
                column.kind,
                object.get(&column.name).unwrap_or(&JsonValue::Null),
            )?;
        }
        query.execute(&mut **tx).await.map_err(|error| {
            StateError::from(BackupStoreFault::RowNotImported {
                table: table.to_owned(),
                line: line_number + 1,
                error,
            })
        })?;
        if let Some(column) = carried {
            for (sql, args) in carried_attribute_statements(
                table,
                column,
                &object,
                crate::persistence::sql_runtime::SqlEngine::Postgres,
            )? {
                SqlConn::Postgres(tx).execute(&sql, &args).await?;
            }
        }
        if let Some(nzb) = history_nzbs.then(|| history_nzb(&object)).flatten() {
            let query =
                sqlx::query("INSERT INTO job_nzbs (job_id, nzb_zstd) VALUES ($1::bigint, $2)");
            let query = bind_postgres_value(
                query,
                PostgresKind::Int8,
                object.get("job_id").unwrap_or(&JsonValue::Null),
            )?;
            bind_postgres_value(query, PostgresKind::Bytea, nzb)?
                .execute(&mut **tx)
                .await
                .map_err(|error| {
                    StateError::from(BackupStoreFault::NzbNotImported {
                        table: table.to_owned(),
                        line: line_number + 1,
                        error,
                    })
                })?;
        }
    }
    Ok(())
}

// A table's part of a backup, from its start.
fn open(path: &Path, mode: OpenMode) -> Result<DiskCursor, StateError> {
    let file = Disk::local()
        .open_blocking(&Location::local(path), mode)
        .map_err(db_err)?;
    Ok(file.cursor(0))
}

fn read_ndjson_rows(path: &Path) -> Result<NdjsonRows, StateError> {
    let file = open(path, OpenMode::Read)?;
    Ok(NdjsonRows {
        reader: BufReader::new(file),
        display: path.display().to_string(),
        line_number: 0,
        line: Vec::with_capacity(16 * 1024),
        line_limit: backup_payload_limit(),
    })
}

fn backup_payload_limit() -> usize {
    usize::try_from(
        RuntimeSecurityConfig::from_env_or_default_for_tests().backup_upload_limit_bytes,
    )
    .unwrap_or(usize::MAX)
}

fn read_bounded_line<R: BufRead>(
    reader: &mut R,
    line: &mut Vec<u8>,
    limit: usize,
) -> Result<usize, StateError> {
    loop {
        let available = reader.fill_buf().map_err(db_err)?;
        if available.is_empty() {
            return Ok(line.len());
        }
        let newline = available.iter().position(|byte| *byte == b'\n');
        let take = newline.map_or(available.len(), |index| index + 1);
        let content = newline.unwrap_or(take);
        if line.len().saturating_add(content) > limit {
            return Err(StateError::from(BackupStoreFault::RowTooLarge(limit)));
        }
        line.extend_from_slice(&available[..take]);
        reader.consume(take);
        if newline.is_some() {
            return Ok(line.len());
        }
    }
}

fn bind_sqlite_value<'q>(
    query: Query<'q, Sqlite, SqliteArguments>,
    value: &'q JsonValue,
) -> Result<Query<'q, Sqlite, SqliteArguments>, StateError> {
    Ok(match value {
        JsonValue::Null => query.bind(None::<String>),
        JsonValue::Bool(value) => query.bind(i64::from(*value)),
        JsonValue::Number(value) => {
            if let Some(integer) = value.as_i64() {
                query.bind(integer)
            } else {
                query.bind(value.as_f64())
            }
        }
        JsonValue::String(value) => query.bind(value),
        JsonValue::Object(_) if is_blob(value) => query.bind(blob_bytes(value)?),
        JsonValue::Array(_) | JsonValue::Object(_) => query.bind(value.to_string()),
    })
}

fn bind_postgres_value<'q>(
    query: Query<'q, Postgres, PgArguments>,
    kind: PostgresKind,
    value: &'q JsonValue,
) -> Result<Query<'q, Postgres, PgArguments>, StateError> {
    Ok(match (kind, value) {
        (PostgresKind::Bytea, JsonValue::Null) => query.bind(None::<Vec<u8>>),
        (PostgresKind::Bytea, value) => query.bind(blob_bytes(value)?),
        (PostgresKind::Json | PostgresKind::Jsonb, JsonValue::Null) => {
            query.bind(None::<sqlx::types::Json<JsonValue>>)
        }
        (PostgresKind::Json | PostgresKind::Jsonb, value) => {
            query.bind(sqlx::types::Json(value.clone()))
        }
        (
            PostgresKind::Bool
            | PostgresKind::Int2
            | PostgresKind::Int4
            | PostgresKind::Int8
            | PostgresKind::Float4
            | PostgresKind::Float8
            | PostgresKind::Numeric
            | PostgresKind::Timestamp
            | PostgresKind::TimestampTz
            | PostgresKind::Date
            | PostgresKind::Text,
            value,
        ) => match value {
            JsonValue::Null => query.bind(None::<String>),
            JsonValue::Bool(value) => query.bind(value.to_string()),
            JsonValue::Number(value) => query.bind(value.to_string()),
            JsonValue::String(value) => query.bind(value),
            JsonValue::Array(_) | JsonValue::Object(_) => query.bind(value.to_string()),
        },
    })
}

fn is_blob(value: &JsonValue) -> bool {
    value
        .as_object()
        .and_then(|object| object.get(BLOB_MARKER_TYPE))
        .and_then(JsonValue::as_str)
        == Some("blob")
}

fn blob_bytes(value: &JsonValue) -> Result<Vec<u8>, StateError> {
    let encoded = value
        .as_object()
        .and_then(|object| object.get(BLOB_MARKER_BASE64))
        .and_then(JsonValue::as_str)
        .ok_or_else(|| StateError::from(BackupStoreFault::BlobMissing))?;
    STANDARD.decode(encoded).map_err(db_err)
}

#[derive(Clone)]
struct PostgresColumn {
    name: String,
    kind: PostgresKind,
    nullable: bool,
    has_default: bool,
}

async fn postgres_column_info(
    conn: &mut sqlx::PgConnection,
    table: &str,
) -> Result<Vec<PostgresColumn>, StateError> {
    sqlx::query(
        "SELECT column_name, udt_name,
                is_nullable = 'YES' AS nullable,
                column_default IS NOT NULL OR is_identity = 'YES' AS has_default
           FROM information_schema.columns
          WHERE table_schema = current_schema() AND table_name = $1
          ORDER BY ordinal_position",
    )
    .bind(table)
    .fetch_all(conn)
    .await
    .map_err(db_err)?
    .into_iter()
    .map(|row| {
        Ok(PostgresColumn {
            name: row.try_get("column_name").map_err(db_err)?,
            kind: PostgresKind::of(&row.try_get::<String, _>("udt_name").map_err(db_err)?),
            nullable: row.try_get("nullable").map_err(db_err)?,
            has_default: row.try_get("has_default").map_err(db_err)?,
        })
    })
    .collect()
}

#[expect(
    clippy::disallowed_methods,
    reason = "writer gate: backup import on the live database, outside the gate by ruling, idle at the time"
)]
async fn repair_sqlite_sequences(conn: &mut sqlx::SqliteConnection) -> Result<(), StateError> {
    let has_sequence_table: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM sqlite_master
          WHERE type = 'table' AND name = 'sqlite_sequence'",
    )
    .fetch_one(&mut *conn)
    .await
    .map_err(db_err)?;
    if has_sequence_table != 0 {
        sqlx::query("DELETE FROM sqlite_sequence")
            .execute(&mut *conn)
            .await
            .map_err(db_err)?;
    }
    Ok(())
}

async fn validate_sqlite_counts(
    conn: &mut sqlx::SqliteConnection,
    expected: &BTreeMap<String, TablePartMetadata>,
) -> Result<(), StateError> {
    for (table, metadata) in expected {
        let query = format!("SELECT COUNT(*) FROM {}", quote_identifier(table));
        let actual: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(query.as_str()))
            .fetch_one(&mut *conn)
            .await
            .map_err(db_err)?;
        if actual as u64 != metadata.rows {
            return Err(StateError::from(BackupStoreFault::RowCount {
                table: table.to_owned(),
                expected: metadata.rows,
                found: actual as u64,
            }));
        }
    }
    Ok(())
}

async fn validate_postgres_counts(
    tx: &mut sqlx::Transaction<'_, Postgres>,
    expected: &BTreeMap<String, TablePartMetadata>,
) -> Result<(), StateError> {
    for (table, metadata) in expected {
        let query = format!("SELECT COUNT(*) FROM {}", quote_identifier(table));
        let actual: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(query.as_str()))
            .fetch_one(&mut **tx)
            .await
            .map_err(db_err)?;
        if actual as u64 != metadata.rows {
            return Err(StateError::from(BackupStoreFault::RowCount {
                table: table.to_owned(),
                expected: metadata.rows,
                found: actual as u64,
            }));
        }
    }
    Ok(())
}

#[expect(
    clippy::disallowed_methods,
    reason = "writer gate: Postgres, no writer gate"
)]
async fn repair_postgres_sequences(
    tx: &mut sqlx::Transaction<'_, Postgres>,
) -> Result<(), StateError> {
    let rows = sqlx::query(
        "SELECT ns.nspname AS sequence_schema, seq.relname AS sequence_name,
                tbl.relname AS table_name, att.attname AS column_name
           FROM pg_class seq
           JOIN pg_namespace ns ON ns.oid = seq.relnamespace
           JOIN pg_depend dep ON dep.objid = seq.oid AND dep.deptype = 'a'
           JOIN pg_class tbl ON tbl.oid = dep.refobjid
           JOIN pg_attribute att ON att.attrelid = tbl.oid AND att.attnum = dep.refobjsubid
          WHERE seq.relkind = 'S' AND ns.nspname = current_schema()",
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(db_err)?;
    for row in rows {
        let schema: String = row.try_get("sequence_schema").map_err(db_err)?;
        let sequence: String = row.try_get("sequence_name").map_err(db_err)?;
        let table: String = row.try_get("table_name").map_err(db_err)?;
        let column: String = row.try_get("column_name").map_err(db_err)?;
        let qualified = format!(
            "{}.{}",
            quote_identifier(&schema),
            quote_identifier(&sequence)
        );
        let query = format!(
            "SELECT setval(
                $1::regclass,
                GREATEST(COALESCE((SELECT MAX({}) FROM {}), 0), 1),
                COALESCE((SELECT MAX({}) FROM {}), 0) > 0
             )",
            quote_identifier(&column),
            quote_identifier(&table),
            quote_identifier(&column),
            quote_identifier(&table),
        );
        sqlx::query(sqlx::AssertSqlSafe(query.as_str()))
            .bind(qualified)
            .execute(&mut **tx)
            .await
            .map_err(db_err)?;
    }
    Ok(())
}

pub fn verify_table_parts(
    root: &Path,
    expected: &BTreeMap<String, TablePartMetadata>,
) -> Result<(), StateError> {
    for (table, metadata) in expected {
        let declared_columns = metadata.columns.iter().cloned().collect::<BTreeSet<_>>();
        if declared_columns.len() != metadata.columns.len()
            || metadata.checksum.len() != 64
            || !metadata
                .checksum
                .bytes()
                .all(|byte| byte.is_ascii_hexdigit())
        {
            return Err(StateError::from(BackupStoreFault::PartMetadata(
                table.to_owned(),
            )));
        }
        let path = root.join("tables").join(format!("{table}.ndjson"));
        let mut reader = BufReader::new(open(&path, OpenMode::Read)?);
        let mut hasher = blake3::Hasher::new();
        let mut rows = 0_u64;
        let mut buffer = Vec::new();
        let line_limit = backup_payload_limit();
        loop {
            buffer.clear();
            let read = read_bounded_line(&mut reader, &mut buffer, line_limit)?;
            if read == 0 {
                break;
            }
            hasher.update(&buffer);
            if buffer.iter().any(|byte| !byte.is_ascii_whitespace()) {
                #[cfg_attr(
                    dylint_lib = "direct_json",
                    allow(direct_json, reason = "a negative zero is kept")
                )]
                let value = serde_json::from_slice::<JsonValue>(&buffer).map_err(db_err)?;
                let object = value.as_object().ok_or_else(|| {
                    StateError::from(BackupStoreFault::TableRowNotObject(table.to_owned()))
                })?;
                let row_columns = object.keys().cloned().collect::<BTreeSet<_>>();
                if row_columns != declared_columns {
                    return Err(StateError::from(BackupStoreFault::RowColumns(
                        table.to_owned(),
                    )));
                }
                rows += 1;
            }
        }
        let checksum = hasher.finalize().to_hex().to_string();
        if checksum != metadata.checksum || rows != metadata.rows {
            return Err(StateError::from(BackupStoreFault::Checksum(
                table.to_owned(),
            )));
        }
    }
    Ok(())
}

pub fn read_table_objects(
    root: &Path,
    table: &str,
) -> Result<Vec<JsonMap<String, JsonValue>>, StateError> {
    let mut rows = Vec::new();
    visit_table_objects(root, table, |row| {
        rows.push(row);
        Ok(())
    })?;
    Ok(rows)
}

pub fn visit_table_objects<F>(root: &Path, table: &str, mut visit: F) -> Result<(), StateError>
where
    F: FnMut(JsonMap<String, JsonValue>) -> Result<(), StateError>,
{
    let path = root.join("tables").join(format!("{table}.ndjson"));
    if !Disk::local()
        .exists_blocking(&Location::local(path.as_path()))
        .unwrap_or(false)
    {
        return Ok(());
    }
    for row in read_ndjson_rows(&path)? {
        let (_, row) = row?;
        visit(row)?;
    }
    Ok(())
}

pub fn rewrite_table_objects<F>(
    root: &Path,
    table: &str,
    mut rewrite: F,
) -> Result<TablePartMetadata, StateError>
where
    F: FnMut(&mut JsonMap<String, JsonValue>) -> Result<(), StateError>,
{
    let path = root.join("tables").join(format!("{table}.ndjson"));
    let parent = path
        .parent()
        .ok_or_else(|| StateError::from(BackupStoreFault::NoParent))?;
    let mut staged = tempfile::NamedTempFile::new_in(parent).map_err(db_err)?;
    let mut writer = BufWriter::new(staged.as_file_mut());
    let mut hasher = blake3::Hasher::new();
    let mut line = Vec::new();
    let mut columns = BTreeSet::new();
    let mut row_count = 0_u64;
    for row in read_ndjson_rows(&path)? {
        let (_, mut row) = row?;
        rewrite(&mut row)?;
        columns.extend(row.keys().cloned());
        line.clear();
        #[cfg_attr(
            dylint_lib = "direct_json",
            allow(direct_json, reason = "a negative zero is kept")
        )]
        serde_json::to_writer(&mut line, &row).map_err(db_err)?;
        line.push(b'\n');
        writer.write_all(&line).map_err(db_err)?;
        hasher.update(&line);
        row_count += 1;
    }
    writer.flush().map_err(db_err)?;
    drop(writer);
    staged.as_file().sync_all().map_err(db_err)?;
    staged
        .persist(&path)
        .map_err(|error| db_err(StoreFault::NotPersisted(error.error)))?;
    Ok(TablePartMetadata {
        rows: row_count,
        columns: columns.into_iter().collect(),
        checksum: hasher.finalize().to_hex().to_string(),
    })
}

pub fn append_table_objects(
    root: &Path,
    table: &str,
    rows: &[JsonMap<String, JsonValue>],
    metadata: &TablePartMetadata,
) -> Result<TablePartMetadata, StateError> {
    if rows.is_empty() {
        return Ok(metadata.clone());
    }
    let declared_columns = metadata.columns.iter().cloned().collect::<BTreeSet<_>>();
    for row in rows {
        if row.keys().cloned().collect::<BTreeSet<_>>() != declared_columns {
            return Err(StateError::from(BackupStoreFault::AppendedColumns(
                table.to_owned(),
            )));
        }
    }
    let path = root.join("tables").join(format!("{table}.ndjson"));
    let file = Disk::local()
        .open_blocking(&Location::local(path.as_path()), OpenMode::Existing)
        .map_err(db_err)?;
    let end = file.len().map_err(db_err)?;
    let mut file = file.cursor(end);
    for row in rows {
        #[cfg_attr(
            dylint_lib = "direct_json",
            allow(direct_json, reason = "a negative zero is kept")
        )]
        serde_json::to_writer(&mut file, row).map_err(db_err)?;
        file.write_all(b"\n").map_err(db_err)?;
    }
    file.file()
        .sync()
        .map_err(db_err)?
        .noted(&Location::local(path.as_path()));

    let mut source = open(&path, OpenMode::Read)?;
    let mut hasher = blake3_scryer_media::Hasher::new();
    let mut buffer = vec![0_u8; 1 << 20];
    loop {
        match std::io::Read::read(&mut source, &mut buffer) {
            Ok(0) => break,
            Ok(read) => {
                hasher.update(&buffer[..read]);
            }
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {}
            Err(error) => return Err(db_err(error)),
        }
    }
    Ok(TablePartMetadata {
        rows: metadata
            .rows
            .checked_add(u64::try_from(rows.len()).map_err(db_err)?)
            .ok_or_else(|| StateError::from(BackupStoreFault::RowCountOverflow))?,
        columns: metadata.columns.clone(),
        checksum: hasher.finalize().to_hex().to_string(),
    })
}

fn db_err(error: impl Into<weaver_server_db::persistence::StoreFault>) -> StateError {
    StateError::Database(error.into())
}

pub async fn validate_legacy_encryption_key(
    path: &Path,
    key: Option<&crate::persistence::encryption::EncryptionKey>,
) -> Result<(), StateError> {
    let options = sqlx::sqlite::SqliteConnectOptions::new()
        .filename(path)
        .read_only(true)
        .create_if_missing(false);
    let mut conn = sqlx::SqliteConnection::connect_with(&options)
        .await
        .map_err(db_err)?;
    let tables = sqlx::query_scalar::<_, String>(
        "SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name",
    )
    .fetch_all(&mut conn)
    .await
    .map_err(db_err)?;
    for table in tables {
        if is_engine_internal_table(&table) {
            continue;
        }
        let columns = sqlite_table_columns(&mut conn, &table).await?;
        for column in columns {
            let query = format!(
                "SELECT CAST({column} AS TEXT) FROM {table}
                  WHERE typeof({column}) = 'text' AND {column} LIKE 'enc:v1:%'",
                column = quote_identifier(&column),
                table = quote_identifier(&table),
            );
            let values = sqlx::query_scalar::<_, String>(sqlx::AssertSqlSafe(query.as_str()))
                .fetch_all(&mut conn)
                .await
                .map_err(db_err)?;
            // A value sealed as bytes (`enc:b1:`), which the text check
            // above never sees: one of the column, the first found. Every
            // one is sealed with the one instance key, so one proves the
            // key, and one such value can be a whole torrent file: the
            // column's are never all in memory at once.
            let query = format!(
                "SELECT {column} FROM {table}
                  WHERE typeof({column}) = 'blob' AND substr({column}, 1, 7) = x'{prefix}'
                  LIMIT 1",
                column = quote_identifier(&column),
                table = quote_identifier(&table),
                prefix = sealed_bytes_prefix_hex(),
            );
            let sealed = sqlx::query_scalar::<_, Vec<u8>>(sqlx::AssertSqlSafe(query.as_str()))
                .fetch_optional(&mut conn)
                .await
                .map_err(db_err)?;
            if values.is_empty() && sealed.is_none() {
                continue;
            }
            let key = key.ok_or_else(|| StateError::from(BackupStoreFault::LegacyNoKey))?;
            for value in values {
                crate::persistence::encryption::decrypt_value(key, &value)
                    .map_err(StateError::from)?;
            }
            if let Some(sealed) = sealed {
                crate::persistence::encryption::decrypt_bytes(key, &sealed)
                    .map_err(StateError::from)?;
            }
        }
    }
    Ok(())
}

// `enc:b1:` as SQLite writes a blob literal's digits.
fn sealed_bytes_prefix_hex() -> String {
    crate::persistence::encryption::ENCRYPTED_BYTES_PREFIX
        .iter()
        .map(|byte| format!("{byte:02X}"))
        .collect()
}

// Export an existing schema before opening the application database or running migrations.
#[cfg(any(test, feature = "test-support"))]
pub async fn export_before_migrations(
    target: &crate::persistence::database_target::DatabaseTarget,
) -> Result<LogicalBackupExport, StateError> {
    export_before_migrations_cancellable(target, super::archive::BackupCancellation::new()).await
}

pub async fn export_before_migrations_cancellable(
    target: &crate::persistence::database_target::DatabaseTarget,
    cancellation: super::archive::BackupCancellation,
) -> Result<LogicalBackupExport, StateError> {
    use crate::persistence::database_target::DatabaseTarget;
    let staging = super::create_backup_temp_dir().map_err(db_err)?;
    let tables_dir = staging.path().join("tables");
    Disk::local()
        .create_dir_all_blocking(&Location::local(tables_dir.as_path()))
        .map_err(db_err)?;
    let (source_engine, schema_version, tables) = match target {
        DatabaseTarget::PostgresUrl(url) => {
            let pool = sqlx::postgres::PgPoolOptions::new()
                .max_connections(1)
                .connect(url)
                .await
                .map_err(db_err)?;
            let result = async {
                let version = sqlx::query_scalar::<_, i64>("SELECT version FROM schema_version")
                    .fetch_one(&pool)
                    .await
                    .map_err(db_err)?;
                let tables =
                    export_postgres(pool.clone(), &tables_dir, true, &cancellation).await?;
                Ok::<_, StateError>((SqlEngine::Postgres, version, tables))
            }
            .await;
            pool.close().await;
            result?
        }
        target => {
            let path = target
                .sqlite_path()?
                .ok_or_else(|| StateError::from(BackupStoreFault::NoPath))?;
            let options = SqliteConnectOptions::new()
                .filename(&path)
                .read_only(true)
                .create_if_missing(false);
            let mut connection = sqlx::SqliteConnection::connect_with(&options)
                .await
                .map_err(db_err)?;
            let version = sqlx::query_scalar::<_, i64>("SELECT version FROM schema_version")
                .fetch_one(&mut connection)
                .await
                .map_err(db_err)?;
            connection.close().await.map_err(db_err)?;
            (
                SqlEngine::Sqlite,
                version,
                export_sqlite(&path, &tables_dir, true, &cancellation).await?,
            )
        }
    };
    Ok(LogicalBackupExport {
        staging,
        source_engine,
        schema_version,
        tables,
    })
}

#[cfg(test)]
mod logical_reader_tests {
    use super::*;
    use crate::history::persistence::HistoryPersistenceInsertJobHistoryQueries;
    use crate::history::persistence::HistoryPersistenceRecordArchivedHistoryFilesInternalQueries;
    use crate::history::queries::HistoryQueries;
    use crate::jobs::JobsDownloadSummaryPersistenceQueries;
    use crate::operations::recovery::credentials::StoredCredentialQueries;
    use crate::post_processing::instances::PostProcessingInstancesInternalQueries;
    use crate::post_processing::instances::PostProcessingInstancesQueries;
    use crate::post_processing::secrets::PostProcessingSecretsQueries;
    use crate::post_processing::settings::PostProcessingSettingsQueries;
    use crate::proxies::ProxiesDnsPersistenceQueries;
    use crate::proxies::ProxiesNetworkPersistenceQueries;
    use crate::proxies::ProxiesPersistenceQueries;
    use crate::settings::persistence::SettingsPersistenceQueries;
    use crate::settings::queries::SettingsQueries;

    #[tokio::test]
    async fn pre_migration_export_preserves_unclassified_tables_and_checks_cancellation() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("source.db");
        let options = SqliteConnectOptions::new()
            .filename(&path)
            .create_if_missing(true);
        let mut conn = sqlx::SqliteConnection::connect_with(&options)
            .await
            .unwrap();
        sqlx::raw_sql("CREATE TABLE schema_version (version INTEGER); INSERT INTO schema_version VALUES (1); CREATE TABLE retired_settings (id INTEGER PRIMARY KEY, value TEXT); INSERT INTO retired_settings VALUES (7, 'retained');")
            .execute(&mut conn).await.unwrap();
        assert!(validate_sqlite_catalog(&mut conn).await.is_err());
        conn.close().await.unwrap();
        let target = crate::persistence::database_target::DatabaseTarget::SqlitePath(path.clone());
        let export = export_before_migrations(&target).await.unwrap();
        assert_eq!(export.tables["retired_settings"].rows, 1);
        assert_eq!(
            read_table_objects(export.staging.path(), "retired_settings").unwrap()[0]["value"],
            "retained"
        );

        let tables = tempfile::tempdir().unwrap();
        let mut conn = sqlx::SqliteConnection::connect_with(&options)
            .await
            .unwrap();
        let cancellation = super::super::archive::BackupCancellation::new();
        export_sqlite_table(&mut conn, "schema_version", tables.path(), &cancellation)
            .await
            .unwrap();
        cancellation.cancel();
        let error =
            export_sqlite_table(&mut conn, "retired_settings", tables.path(), &cancellation)
                .await
                .unwrap_err();
        assert!(error.to_string().contains("cancelled"));
        assert!(!tables.path().join("retired_settings.ndjson").exists());
    }

    #[test]
    fn restore_manifest_requires_the_complete_export_catalog() {
        let expected = BTreeMap::from([("settings".to_string(), TablePartMetadata::default())]);
        let export = vec!["settings".to_string(), "servers".to_string()];

        let error = validate_manifest_tables(&expected, &export).unwrap_err();

        assert!(error.to_string().contains("missing [servers]"));
    }

    #[tokio::test]
    async fn i2p_restore_requires_new_consent_for_an_explicit_relay_endpoint() {
        use weaver_server_db::persistence::i2p::SqlRouterStore;

        const TABLE: &str = "i2p_router_settings";
        let db = Database::open_in_memory().unwrap();
        let store = SqlRouterStore::new(db.datastore(), &EncryptionKey::generate()).unwrap();
        let mut saved = I2pSettings {
            listen_port: Some(17777),
            ..Default::default()
        };
        saved.router.relay = Some(Default::default());
        saved.automatic.tcp = false;
        saved.router.limits.links = 91;
        store.save_settings(&saved).await.unwrap();
        let mut archive = db.export_logical_backup().unwrap();
        let tables = archive.staging.path().join("tables");

        // A relay configured for automatic discovery has no binding to drop.
        db.import_logical_backup(&tables, &archive.tables, archive.schema_version)
            .unwrap();
        assert!(store.settings().await.unwrap() == saved);

        // Restoring on the same route must not republish the old address
        // or start discovering a replacement without an explicit opt-in.
        let bound = rewrite_table_objects(archive.staging.path(), TABLE, |row| {
            row.insert("public_route".into(), encode_blob(&[7; 32]));
            row.insert("public_endpoint".into(), "192.0.2.1:17777".into());
            Ok(())
        })
        .unwrap();
        archive.tables.insert(TABLE.into(), bound);
        db.import_logical_backup(&tables, &archive.tables, archive.schema_version)
            .unwrap();
        saved.router.relay = None;
        assert!(store.settings().await.unwrap() == saved);

        // The original binding must still pass validation before it is cleared.
        let malformed = rewrite_table_objects(archive.staging.path(), TABLE, |row| {
            row.insert("public_endpoint".into(), "invalid".into());
            Ok(())
        })
        .unwrap();
        archive.tables.insert(TABLE.into(), malformed);
        let error = db
            .import_logical_backup(&tables, &archive.tables, archive.schema_version)
            .unwrap_err();
        assert!(matches!(
            error,
            StateError::I2p(weaver_server_db::persistence::i2p::I2pFault::Refused)
        ));
        assert!(store.settings().await.unwrap() == saved);
    }

    // A restore resets what each rule matched, so an enabled rule comes back
    // as a dry run and asks to be confirmed again. The others are as they were.
    #[test]
    fn an_enabled_rule_is_restored_as_a_dry_run() {
        use weaver_server_rules_store::{
            Candidate, CandidateState, Confirmed, DryRunReason, JobId, RuleFamily, RuleMode,
            RuleRow, RulesStore,
        };

        let source = RulesStore::new(Database::open_in_memory().unwrap());
        let add = |name: &str| {
            let rego = format!("package {name}");
            source
                .create_rule(name, RuleFamily::Job, rego, [7; 32], None, 5, 60, 1)
                .unwrap()
        };
        let enabled = add("enabled");
        let confirmed = Confirmed {
            revision: enabled.revision,
            count: 1,
        };
        let enabled = source
            .set_mode(enabled.id, RuleMode::Enabled, None, Some(confirmed), 2)
            .unwrap();
        let off = add("off");
        let off = source
            .set_mode(off.id, RuleMode::Disabled, None, None, 2)
            .unwrap();
        let edited = add("edited");
        let edited = source
            .set_mode(
                edited.id,
                RuleMode::DryRun,
                Some(DryRunReason::Edited),
                None,
                2,
            )
            .unwrap();
        source
            .put_candidates(&[Candidate {
                rule_id: enabled.id,
                job_id: JobId(1),
                revision: enabled.revision,
                state: CandidateState::Acted,
                first_match_ms: 1,
                due_ms: None,
            }])
            .unwrap();
        let archive = source.database().export_logical_backup().unwrap();
        let tables = archive.staging.path().join("tables");
        assert_eq!(archive.tables["rules"].rows, 3);
        assert!(!archive.tables.contains_key("rule_candidates"));

        let target = RulesStore::new(Database::open_in_memory().unwrap());
        target
            .database()
            .import_logical_backup(&tables, &archive.tables, archive.schema_version)
            .unwrap();
        let stopped = RuleRow {
            mode: RuleMode::DryRun,
            dry_run_reason: Some(DryRunReason::Restored),
            confirmed: None,
            ..enabled.clone()
        };
        assert_eq!(target.rules().unwrap(), [stopped, off, edited]);
        assert_eq!(
            target.current_source(enabled.id).unwrap(),
            source.current_source(enabled.id).unwrap()
        );
        assert_eq!(target.candidate_counts().unwrap(), []);
    }

    #[test]
    fn older_bundle_restores_despite_retired_and_newer_tables() {
        let source = Database::open_in_memory().unwrap();
        let mut archive = source.export_logical_backup().unwrap();
        let tables = archive.staging.path().join("tables");
        std::fs::write(
            tables.join("retired_settings.ndjson"),
            b"{\"id\":7,\"value\":\"retained\"}\n",
        )
        .unwrap();
        archive.tables.insert(
            "retired_settings".into(),
            TablePartMetadata {
                rows: 1,
                columns: vec!["id".into(), "value".into()],
                checksum: String::new(),
            },
        );
        // The source predates this table, so its bundle has no part for it.
        archive.tables.remove("rss_seen_items");

        let target = Database::open_in_memory().unwrap();
        let error = target
            .import_logical_backup(&tables, &archive.tables, archive.schema_version)
            .unwrap_err();
        assert!(error.to_string().contains("unexpected [retired_settings]"));

        target
            .import_logical_backup(&tables, &archive.tables, archive.schema_version - 1)
            .unwrap();
        assert_eq!(target.list_egress_interfaces().unwrap().len(), 1);
    }

    // A WireGuard proxy whose tunnel lists one DNS server.
    fn wireguard_tunnel() -> crate::proxies::ProxyProfile {
        use crate::proxies::{ProxyKind, ProxyProfile, ProxySecrets};
        use base64::Engine;
        let key = |seed: u8| base64::engine::general_purpose::STANDARD.encode([seed; 32]);
        ProxyProfile {
            dns_profile_id: 0,
            id: 0,
            name: "tunnel".into(),
            kind: ProxyKind::WireGuard,
            enabled: true,
            host: "192.0.2.10".into(),
            port: 51820,
            dns_servers: vec!["10.63.0.1".parse().unwrap()],
            tunnel_addresses: vec!["10.63.0.2/32".into()],
            peer_public_key: Some(key(2)),
            mtu: 1420,
            keepalive_seconds: None,
            timeout_seconds: 30,
            host_key_fingerprint: None,
            revision: 0,
            natpmp: false,
            forwarded_port: None,
            i2p: None,
            i2p_mode: Default::default(),
            registered_dns_servers: None,
            secrets: ProxySecrets {
                private_key: Some(key(1)),
                ..Default::default()
            },
        }
    }

    // A bundle holding a proxy other than WireGuard that lists DNS servers,
    // which no save takes, is refused whole with what a save says.
    #[test]
    fn a_bundle_with_a_proxy_no_save_would_take_is_refused() {
        let source = Database::open_in_memory().unwrap();
        source.save_proxy_profile(&wireguard_tunnel()).unwrap();
        let mut archive = source.export_logical_backup().unwrap();
        let tables = archive.staging.path().join("tables");
        let metadata = rewrite_table_objects(archive.staging.path(), "proxy_profiles", |row| {
            let mut config: JsonValue =
                serde_json::from_str(row["config"].as_str().unwrap()).unwrap();
            config["kind"] = "Socks5".into();
            config["tunnel_addresses"] = serde_json::json!([]);
            config["peer_public_key"] = JsonValue::Null;
            row.insert("config".into(), JsonValue::from(config.to_string()));
            row.insert("password".into(), JsonValue::Null);
            Ok(())
        })
        .unwrap();
        assert_eq!(metadata.rows, 1);
        archive.tables.insert("proxy_profiles".into(), metadata);

        let target = Database::open_in_memory().unwrap();
        let error = target
            .import_logical_backup(&tables, &archive.tables, archive.schema_version)
            .unwrap_err();
        assert_eq!(
            error.refusal().map(|refusal| refusal.code.as_str()),
            Some(
                crate::proxies::NetworkRefusal::ProxyDnsServerInvalid
                    .code()
                    .as_str()
            )
        );
        assert!(target.list_proxy_profiles().unwrap().is_empty());
    }

    // A bundle holding a proxy that lists one DNS server twice, which no
    // save takes, is refused whole with what a save says.
    #[test]
    fn a_bundle_with_a_proxy_listing_a_server_twice_is_refused() {
        let source = Database::open_in_memory().unwrap();
        source.save_proxy_profile(&wireguard_tunnel()).unwrap();
        let mut archive = source.export_logical_backup().unwrap();
        let tables = archive.staging.path().join("tables");
        let metadata = rewrite_table_objects(archive.staging.path(), "proxy_profiles", |row| {
            let mut config: JsonValue =
                serde_json::from_str(row["config"].as_str().unwrap()).unwrap();
            let server = config["dns_servers"][0].clone();
            config["dns_servers"].as_array_mut().unwrap().push(server);
            row.insert("config".into(), JsonValue::from(config.to_string()));
            Ok(())
        })
        .unwrap();
        archive.tables.insert("proxy_profiles".into(), metadata);

        let target = Database::open_in_memory().unwrap();
        let error = target
            .import_logical_backup(&tables, &archive.tables, archive.schema_version)
            .unwrap_err();
        assert_eq!(
            error.refusal().map(|refusal| refusal.code.as_str()),
            Some(
                crate::proxies::NetworkRefusal::ProxyDnsServerDuplicate
                    .code()
                    .as_str()
            )
        );
        assert!(target.list_proxy_profiles().unwrap().is_empty());
    }

    // A share comes back whole, its password sealed in the bundle.
    #[test]
    fn a_share_and_its_password_survive_a_logical_backup() {
        use crate::shares::{ShareConfig, SharesPersistenceQueries};
        let key = EncryptionKey::generate();
        let mut source = Database::open_in_memory().unwrap();
        source.set_encryption_key(key.clone());
        source
            .insert_share(&ShareConfig {
                name: "nas".into(),
                host: "nas.invalid".into(),
                share: "media".into(),
                username: "media-writer".into(),
                password: Some("private-password".into()),
                ..ShareConfig::default()
            })
            .unwrap();
        let archive = source.export_logical_backup().unwrap();
        let tables = archive.staging.path().join("tables");
        let mut target = Database::open_in_memory().unwrap();
        target.set_encryption_key(key);
        target
            .import_logical_backup(&tables, &archive.tables, archive.schema_version)
            .unwrap();
        assert_eq!(target.list_shares().unwrap(), source.list_shares().unwrap());
        assert_eq!(target.list_shares().unwrap().len(), 1);
    }

    // Ten listed servers, the most a save takes, over each wire.
    fn ten_servers() -> crate::proxies::DnsServerList {
        use crate::proxies::{DnsServerList, ListedServer, ListedWire};
        DnsServerList {
            id: 0,
            name: "Ten".into(),
            servers: (1..=10)
                .map(|n| ListedServer {
                    address: format!("192.0.2.{n}:853").parse().unwrap(),
                    wire: if n % 2 == 0 {
                        ListedWire::Https {
                            path: "/dns-query".into(),
                            name: (n % 4 == 0).then(|| format!("doh{n}.example")),
                        }
                    } else {
                        ListedWire::Tls {
                            name: Some(format!("dns{n}.example")),
                        }
                    },
                })
                .collect(),
        }
    }

    // A source whose Outbound route asks the ten servers from its egress,
    // validating their answers here.
    fn source_with_listed_dns() -> (
        Database,
        crate::proxies::DnsServerList,
        crate::proxies::DnsProfile,
    ) {
        use crate::proxies::{Consumer, DnsProfile, DnsTransit, DnsTrust, DnsWho, RoutingPolicy};
        let source = Database::open_in_memory().unwrap();
        let list = source.save_dns_server_list(ten_servers(), true).unwrap();
        let profile = source
            .save_dns_profile(
                DnsProfile {
                    kind: crate::proxies::DnsProfileKind::Route,
                    id: 0,
                    name: "Listed".into(),
                    who: DnsWho::Weaver,
                    transit: Some(DnsTransit::Egress),
                    trust: DnsTrust::Validate,
                    server_list_id: Some(list.id),
                    system_fallback: false,
                },
                true,
            )
            .unwrap();
        source
            .save_proxy_routing_policy(
                Consumer::Outbound,
                &RoutingPolicy {
                    dns_profile_id: Some(profile.id),
                    ..RoutingPolicy::default()
                },
            )
            .unwrap();
        (source, list, profile)
    }

    // A route's DNS profile and the server list it asks survive a backup
    // and a restore as they were saved.
    #[test]
    fn a_dns_profile_and_its_list_round_trip_through_a_bundle() {
        let (source, list, profile) = source_with_listed_dns();
        let archive = source.export_logical_backup().unwrap();
        let tables = archive.staging.path().join("tables");

        let target = Database::open_in_memory().unwrap();
        target
            .import_logical_backup(&tables, &archive.tables, archive.schema_version)
            .unwrap();
        assert_eq!(target.list_dns_server_lists().unwrap(), [list]);
        assert_eq!(
            target.load_dns().unwrap().profiles,
            std::collections::HashMap::from([(profile.id, profile.clone())])
        );
        assert_eq!(
            target
                .proxy_routing_policy(crate::proxies::Consumer::Outbound)
                .unwrap()
                .dns_profile(),
            profile.id
        );
    }

    // A bundle holding a server list or a profile no save would take is
    // refused whole, and nothing of it is restored.
    #[test]
    fn a_bundle_with_dns_no_save_would_take_is_refused() {
        let restore = |table: &str, rewrite: &dyn Fn(&mut JsonMap<String, JsonValue>)| {
            let (source, _, _) = source_with_listed_dns();
            let mut archive = source.export_logical_backup().unwrap();
            let tables = archive.staging.path().join("tables");
            let metadata = rewrite_table_objects(archive.staging.path(), table, |row| {
                rewrite(row);
                Ok(())
            })
            .unwrap();
            archive.tables.insert(table.into(), metadata);
            let target = Database::open_in_memory().unwrap();
            let error = target
                .import_logical_backup(&tables, &archive.tables, archive.schema_version)
                .unwrap_err();
            assert!(target.list_dns_server_lists().unwrap().is_empty());
            assert!(target.load_dns().unwrap().profiles.is_empty());
            error.to_string()
        };
        let servers = |row: &mut JsonMap<String, JsonValue>,
                       change: &dyn Fn(&mut Vec<JsonValue>)| {
            let mut stored: JsonValue =
                serde_json::from_str(row["servers"].as_str().unwrap()).unwrap();
            change(stored["servers"].as_array_mut().unwrap());
            row.insert("servers".into(), JsonValue::from(stored.to_string()));
        };
        let eleven = restore("dns_server_lists", &|row| {
            servers(row, &|list| {
                list.push(serde_json::json!({
                    "address": "192.0.2.11:53", "wire": "Plain",
                }))
            });
        });
        let count = crate::proxies::NetworkRefusal::ProxyDnsServerCount.to_string();
        assert!(eleven.contains(&count), "{eleven}");
        let repeated = restore("dns_server_lists", &|row| {
            servers(row, &|list| list[9] = list[0].clone());
        });
        let duplicate = crate::proxies::NetworkRefusal::ProxyDnsServerDuplicate.to_string();
        assert!(repeated.contains(&duplicate), "{repeated}");
        // The host answering takes nothing only Weaver's servers use.
        let loose = restore("dns_profiles", &|row| {
            row.insert("who".into(), "system".into());
        });
        assert!(loose.contains("not in the form a save stores"), "{loose}");
    }

    // A bundle from before a proxy spelled out its DNS names a resolver and
    // a server list. It is restored as a server list and a profile on the
    // route through the proxy, resolving as it did: those servers asked
    // through the proxy.
    #[test]
    fn a_bundle_from_before_spelled_out_dns_restores_it_spelled_out() {
        use crate::proxies::{
            Consumer, DnsTransit, DnsTrust, DnsWho, ListedServer, ListedWire, ProxyKind,
            ProxyProfile, ProxySecrets, ResolvedBy, RoutingPolicy,
        };
        use crate::schema_migrations::proxy_dns_v125::SCHEMA_VERSION;
        // A restore checks a proxy without its keys, which a bundle keeps
        // apart, so the proxy here is one that needs none.
        let socks = ProxyProfile {
            kind: ProxyKind::Socks5,
            dns_servers: vec![],
            tunnel_addresses: vec![],
            peer_public_key: None,
            secrets: ProxySecrets::default(),
            ..wireguard_tunnel()
        };
        let source = Database::open_in_memory().unwrap();
        let saved = source.save_proxy_profile(&socks).unwrap();
        source
            .save_proxy_routing_policy(
                Consumer::Outbound,
                &RoutingPolicy {
                    proxy_ids: vec![saved.id],
                    allow_direct: false,
                    ..RoutingPolicy::default()
                },
            )
            .unwrap();
        let mut archive = source.export_logical_backup().unwrap();
        let tables = archive.staging.path().join("tables");
        // The profile and route as the build before 125 saved them.
        let metadata = rewrite_table_objects(archive.staging.path(), "proxy_profiles", |row| {
            let mut config: JsonValue =
                serde_json::from_str(row["config"].as_str().unwrap()).unwrap();
            let object = config.as_object_mut().unwrap();
            object.insert("resolver".into(), "Proxy".into());
            object.insert("dns_servers".into(), serde_json::json!(["10.63.0.1"]));
            row.insert("config".into(), JsonValue::from(config.to_string()));
            // Sealed with the source's key, which the target does not hold.
            row.insert("password".into(), JsonValue::Null);
            Ok(())
        })
        .unwrap();
        archive.tables.insert("proxy_profiles".into(), metadata);
        let metadata = rewrite_table_objects(archive.staging.path(), "proxy_routes", |row| {
            row.remove("dns_profile_id");
            Ok(())
        })
        .unwrap();
        archive.tables.insert("proxy_routes".into(), metadata);
        archive.tables.remove("dns_server_lists");
        archive.tables.remove("dns_profiles");

        let target = Database::open_in_memory().unwrap();
        target
            .import_logical_backup(&tables, &archive.tables, SCHEMA_VERSION - 1)
            .unwrap();
        let [restored] = target.list_proxy_profiles().unwrap().try_into().unwrap();
        assert!(restored.dns_servers.is_empty());
        let [list] = target.list_dns_server_lists().unwrap().try_into().unwrap();
        assert_eq!(
            list.servers,
            [ListedServer {
                address: "10.63.0.1:53".parse().unwrap(),
                wire: ListedWire::Plain,
            }]
        );
        let [_, profile] = target.list_dns_profiles().unwrap().try_into().unwrap();
        assert_eq!(
            (
                profile.who,
                profile.transit,
                profile.trust,
                profile.server_list_id
            ),
            (
                DnsWho::Weaver,
                Some(DnsTransit::Proxy),
                DnsTrust::AsSent,
                Some(list.id)
            )
        );
        assert_eq!(
            target
                .proxy_routing_policy(Consumer::Outbound)
                .unwrap()
                .dns_profile(),
            profile.id
        );
        assert_eq!(
            profile.resolved_by(Some(ProxyKind::Socks5), false),
            Some(ResolvedBy::ProxyServers)
        );
    }

    // A bundle carries each proxy's keys sealed with the key it also
    // carries, so a restore that holds that key judges a WireGuard or SSH
    // proxy with its keys and brings it back as it was.
    #[test]
    fn a_bundle_with_proxies_that_need_keys_restores_them() {
        use crate::proxies::{ProxyKind, ProxyProfile, ProxySecrets};
        let ssh = ProxyProfile {
            id: 1,
            name: "jump".into(),
            kind: ProxyKind::Ssh,
            port: 22,
            dns_servers: vec![],
            tunnel_addresses: vec![],
            peer_public_key: None,
            secrets: ProxySecrets {
                username: Some("weaver".into()),
                private_key: Some(weaver_tunnel::test_support::CLIENT_ED25519_PEM.into()),
                ..Default::default()
            },
            ..wireguard_tunnel()
        };
        let source = Database::open_in_memory().unwrap();
        let saved = [
            source.save_proxy_profile(&wireguard_tunnel()).unwrap(),
            source.save_proxy_profile(&ssh).unwrap(),
        ];
        let archive = source.export_logical_backup().unwrap();
        let tables = archive.staging.path().join("tables");

        let mut target = Database::open_in_memory().unwrap();
        target.set_encryption_key(source.encryption_key().unwrap().clone());
        target
            .import_logical_backup(&tables, &archive.tables, archive.schema_version)
            .unwrap();
        let restored = target.list_proxy_profiles().unwrap();
        assert_eq!(
            weaver_json::to_value(&restored).unwrap(),
            weaver_json::to_value(&saved).unwrap()
        );
        assert_eq!(restored[0].secrets, saved[0].secrets);
        assert_eq!(restored[1].secrets, saved[1].secrets);
    }

    #[test]
    fn a_bundle_from_before_instances_restores_its_script_wiring_as_instances() {
        use crate::post_processing::instances::InstanceTrigger;
        use crate::post_processing::model::GlobalScriptsRun;
        use crate::schema_migrations::script_instances_v55::SCHEMA_VERSION;

        let root = tempfile::tempdir().unwrap();
        let scripts = std::fs::canonicalize(root.path()).unwrap();
        for name in ["post.sh", "tv.sh"] {
            std::fs::write(
                scripts.join(name),
                "#!/bin/sh\n### NZBGET POST-PROCESSING SCRIPT ###\n",
            )
            .unwrap();
        }
        // The wiring as the build before instances saved it.
        let source = Database::open_in_memory().unwrap();
        let sealed =
            crate::persistence::encryption::seal_value(source.encryption_key().unwrap(), "carried")
                .unwrap();
        for (key, value) in [
            (
                "post_processing.script_directory.v1",
                scripts.to_string_lossy().into_owned(),
            ),
            (
                "post_processing.script_lists.v1",
                serde_json::json!({
                    "global": [{"script": "post.sh"}],
                    "categories": {"tv": [{"script": "tv.sh", "timeoutSeconds": 60}]},
                })
                .to_string(),
            ),
            (
                "post_processing.script_options.v1",
                serde_json::json!({
                    "tv.sh": {"secrets": [{"name": "Token", "ciphertext": sealed.clone()}]},
                })
                .to_string(),
            ),
        ] {
            source.set_setting(key, &value).unwrap();
        }
        let mut archive = source.export_logical_backup().unwrap();
        let tables = archive.staging.path().join("tables");
        // The source predates instances, so its bundle has no part for them.
        for table in [
            "script_instances",
            "script_instance_inputs",
            "script_instance_categories",
            "secrets",
            "feed_scripts",
        ] {
            archive.tables.remove(table);
        }

        // A restore brings the bundle's key along with its values.
        let mut target = Database::open_in_memory().unwrap();
        target.set_encryption_key(source.encryption_key().unwrap().clone());
        target
            .import_logical_backup(&tables, &archive.tables, SCHEMA_VERSION - 1)
            .unwrap();
        assert_eq!(
            target
                .script_instances()
                .unwrap()
                .iter()
                .map(|instance| (
                    instance.script.as_str().to_string(),
                    instance.trigger,
                    instance.categories.clone(),
                    instance.enabled,
                    instance.timeout_seconds,
                ))
                .collect::<Vec<_>>(),
            [
                (
                    "post.sh".to_string(),
                    InstanceTrigger::PostProcessing,
                    vec![],
                    true,
                    None
                ),
                (
                    "tv.sh".to_string(),
                    InstanceTrigger::PostProcessing,
                    vec!["tv".to_string()],
                    true,
                    Some(60)
                ),
            ]
        );
        assert_eq!(
            target
                .post_processing_settings()
                .unwrap()
                .global_scripts_run,
            GlobalScriptsRun::OnlyWithoutCategoryScripts
        );
        for key in [
            "post_processing.script_lists.v1",
            "post_processing.script_options.v1",
        ] {
            assert_eq!(target.get_setting(key).unwrap(), None, "{key}");
        }
        // The saved secret option came across as a named secret the instance
        // links.
        let secrets = target.secrets().unwrap();
        assert_eq!(secrets.len(), 1);
        assert_eq!(secrets[0].name, "tv.sh Token");
        let tv = &target.script_instances().unwrap()[1];
        assert_eq!(
            tv.inputs[0]
                .secret
                .as_ref()
                .map(|secret| secret.id.as_str()),
            Some(secrets[0].id.as_str())
        );
        assert!(matches!(
            target.script_instance_run_inputs(&tv.id).unwrap().unwrap()[0].value(),
            crate::post_processing::model::OptionValue::Secret(value)
                if value.expose_for_execution() == "carried"
        ));
    }

    #[test]
    fn a_bundle_from_before_the_default_list_restores_an_empty_unwanted_list_as_the_default() {
        use crate::post_processing::model::DEFAULT_UNACCEPTABLE_EXTENSIONS;
        use crate::schema_migrations::unwanted_extensions_v56::SCHEMA_VERSION;

        let restored_list = |saved: &str, source_schema_version: i64| {
            let source = Database::open_in_memory().unwrap();
            source
                .set_setting("post_processing.settings.v2", saved)
                .unwrap();
            let archive = source.export_logical_backup().unwrap();
            let tables = archive.staging.path().join("tables");
            let target = Database::open_in_memory().unwrap();
            target
                .import_logical_backup(&tables, &archive.tables, source_schema_version)
                .unwrap();
            target
                .post_processing_settings()
                .unwrap()
                .unacceptable_extensions
        };
        let empty = r#"{"executionEnabled":true,"concurrency":2,"terminationGraceSeconds":10,"pythonInterpreter":null,"powershellInterpreter":null,"batchInterpreter":null,"unacceptableExtensions":[]}"#;
        let operator = r#"{"executionEnabled":true,"concurrency":2,"terminationGraceSeconds":10,"pythonInterpreter":null,"powershellInterpreter":null,"batchInterpreter":null,"unacceptableExtensions":["iso"]}"#;

        assert_eq!(
            restored_list(empty, SCHEMA_VERSION - 1),
            DEFAULT_UNACCEPTABLE_EXTENSIONS.map(String::from).to_vec()
        );
        assert_eq!(
            restored_list(operator, SCHEMA_VERSION - 1),
            vec!["iso".to_string()]
        );
        // A bundle from a build that already shipped the default list carries
        // an empty list only because the operator cleared it.
        assert!(restored_list(empty, SCHEMA_VERSION).is_empty());
    }

    #[test]
    fn named_secrets_and_their_links_round_trip_through_a_bundle() {
        use crate::post_processing::instances::{InstanceTrigger, ScriptInstanceDraft};
        use crate::post_processing::model::{OptionValue, ScriptName};
        use crate::post_processing::secrets::SecretError;
        use crate::proxies::{
            DnsServerList, ListedServer, ListedWire, ProxiesDnsPersistenceQueries,
        };
        use crate::settings::model::TorrentConfig;
        use crate::settings::service::SettingsServiceQueries;

        let source = Database::open_in_memory().unwrap();
        let token = source.create_secret("Mail token", "round-trip").unwrap();
        let unused = source.create_secret("Spare", "unused").unwrap();
        let instance = source
            .create_script_instance(
                ScriptInstanceDraft::new(
                    ScriptName::new("notify.sh").unwrap(),
                    InstanceTrigger::PostProcessing,
                )
                .input("Host", "mail.example.invalid")
                .secret_input("Token", &token.id)
                .sealed_input("Password", "kept-with-the-instance")
                .input("Url", "https://mail.example.invalid/{secret:Mail token}"),
            )
            .unwrap();
        // One that only a DNS server list links, and one the IP filter does.
        let resolver = source.create_secret("Resolver", "for-dns").unwrap();
        let filter = source.create_secret("Filter", "for-list").unwrap();
        let list = source
            .save_dns_server_list(
                DnsServerList {
                    id: 0,
                    name: "Resolvers".into(),
                    servers: vec![ListedServer {
                        address: "192.0.2.53:443".parse().unwrap(),
                        wire: ListedWire::Https {
                            path: format!("/{{secret:{}}}", resolver.id),
                            name: None,
                        },
                    }],
                },
                true,
            )
            .unwrap();
        source
            .save_torrent_config(&TorrentConfig {
                blocklist: Some(format!(
                    "https://lists.example.invalid/{{secret:{}}}",
                    filter.id
                )),
                ..TorrentConfig::default()
            })
            .unwrap();
        let archive = source.export_logical_backup().unwrap();
        let tables = archive.staging.path().join("tables");
        assert_eq!(archive.tables["secrets"].rows, 4);
        // The bundle carries the value sealed, never in clear.
        let rows = read_table_objects(archive.staging.path(), "secrets").unwrap();
        assert!(
            rows.iter()
                .all(|row| !serde_json::to_string(row).unwrap().contains("round-trip"))
        );
        // So it does a secret of the instance's own, in the instance's row.
        let rows = read_table_objects(archive.staging.path(), "script_instance_inputs").unwrap();
        assert_eq!(rows.len(), 4);
        assert!(rows.iter().all(|row| {
            !serde_json::to_string(row)
                .unwrap()
                .contains("kept-with-the-instance")
        }));
        let own = rows.iter().find(|row| row["name"] == "Password").unwrap();
        assert_eq!(own["value"], "");
        assert!(crate::persistence::encryption::is_encrypted(
            own["sealed_value"].as_str().unwrap()
        ));

        let mut target = Database::open_in_memory().unwrap();
        target.set_encryption_key(source.encryption_key().unwrap().clone());
        target
            .import_logical_backup(&tables, &archive.tables, archive.schema_version)
            .unwrap();
        let restored = target.secrets().unwrap();
        assert_eq!(
            restored
                .iter()
                .map(|secret| (
                    secret.id.as_str(),
                    secret.name.as_str(),
                    secret.used_by.len()
                ))
                .collect::<Vec<_>>(),
            [
                (filter.id.as_str(), "Filter", 0),
                (token.id.as_str(), "Mail token", 1),
                (resolver.id.as_str(), "Resolver", 0),
                (unused.id.as_str(), "Spare", 0),
            ]
        );
        assert_eq!(
            target.script_instance(&instance.id).unwrap().unwrap(),
            instance
        );
        let run = target
            .script_instance_run_inputs(&instance.id)
            .unwrap()
            .unwrap();
        assert!(matches!(
            run[1].value(),
            OptionValue::Secret(value) if value.expose_for_execution() == "round-trip"
        ));
        // The instance's own secret came back with it, and no named secret
        // was made of it.
        assert!(
            target
                .script_instance(&instance.id)
                .unwrap()
                .unwrap()
                .inputs[2]
                .sealed
        );
        assert!(matches!(
            run[2].value(),
            OptionValue::Secret(value)
                if value.expose_for_execution() == "kept-with-the-instance"
        ));
        assert!(matches!(
            run[3].value(),
            OptionValue::Secret(value)
                if value.expose_for_execution() == "https://mail.example.invalid/round-trip"
        ));
        assert_eq!(
            target.load_dns().unwrap().lists[&list.id].servers[0].wire,
            ListedWire::Https {
                path: "/for-dns".into(),
                name: None,
            }
        );
        // Each is held by what links it there too.
        for linked in [&token, &resolver, &filter] {
            assert!(matches!(
                target.delete_secret(&linked.id),
                Err(SecretError::InUse(uses)) if uses.len() == 1
            ));
        }
        target.delete_secret(&unused.id).unwrap();
        target
            .validate_encrypted_credentials(source.encryption_key().unwrap())
            .unwrap();
    }

    #[test]
    fn a_restore_replaces_linked_secrets_already_on_the_target() {
        use crate::post_processing::instances::{InstanceTrigger, ScriptInstanceDraft};
        use crate::post_processing::model::{OptionValue, ScriptName};

        let draft = |script: &str| {
            ScriptInstanceDraft::new(
                ScriptName::new(script).unwrap(),
                InstanceTrigger::PostProcessing,
            )
        };
        let source = Database::open_in_memory().unwrap();
        let token = source.create_secret("Mail token", "from-bundle").unwrap();
        let bundled = source
            .create_script_instance(draft("notify.sh").secret_input("Token", &token.id))
            .unwrap();
        let archive = source.export_logical_backup().unwrap();
        let tables = archive.staging.path().join("tables");

        // The target links secrets of its own, one of them under a name that
        // differs from the bundle's only by case.
        let mut target = Database::open_in_memory().unwrap();
        target.set_encryption_key(source.encryption_key().unwrap().clone());
        let clash = target.create_secret("MAIL TOKEN", "on-target").unwrap();
        let other = target.create_secret("Other", "on-target").unwrap();
        let local = target
            .create_script_instance(
                draft("local.sh")
                    .secret_input("Token", &clash.id)
                    .secret_input("Other", &other.id),
            )
            .unwrap();
        assert_ne!(clash.id, token.id);

        target
            .import_logical_backup(&tables, &archive.tables, archive.schema_version)
            .unwrap();

        let restored = target.secrets().unwrap();
        assert_eq!(
            restored
                .iter()
                .map(|secret| (
                    secret.id.as_str(),
                    secret.name.as_str(),
                    secret
                        .used_by
                        .iter()
                        .map(|usage| usage.instance_id.as_str())
                        .collect::<Vec<_>>()
                ))
                .collect::<Vec<_>>(),
            [(token.id.as_str(), "Mail token", vec![bundled.id.as_str()])]
        );
        assert_eq!(
            target.script_instances().unwrap(),
            std::slice::from_ref(&bundled)
        );
        assert!(target.script_instance(&local.id).unwrap().is_none());
        assert!(matches!(
            target.script_instance_run_inputs(&bundled.id).unwrap().unwrap()[0].value(),
            OptionValue::Secret(value) if value.expose_for_execution() == "from-bundle"
        ));
    }

    #[test]
    fn bounded_line_reader_rejects_before_buffering_an_oversized_row() {
        let mut reader = BufReader::new(std::io::Cursor::new(vec![b'x'; 9]));
        let mut line = Vec::new();

        let error = read_bounded_line(&mut reader, &mut line, 8).unwrap_err();

        assert!(error.to_string().contains("exceeds 8 bytes"));
        assert!(line.is_empty());
    }

    #[tokio::test]
    async fn older_schema_rows_only_omit_nullable_or_defaulted_columns() {
        let mut conn = sqlx::SqliteConnection::connect("sqlite::memory:")
            .await
            .unwrap();
        sqlx::query(
            "CREATE TABLE rejected (
                id INTEGER PRIMARY KEY,
                optional TEXT,
                defaulted TEXT NOT NULL DEFAULT 'default',
                required TEXT NOT NULL
             );
             CREATE TABLE accepted (
                id INTEGER PRIMARY KEY,
                optional TEXT,
                defaulted TEXT NOT NULL DEFAULT 'default'
             );",
        )
        .execute(&mut conn)
        .await
        .unwrap();
        let root = tempfile::tempdir().unwrap();
        let row_path = root.path().join("rows.ndjson");
        std::fs::write(&row_path, b"{\"id\":1}\n").unwrap();
        let metadata = TablePartMetadata {
            rows: 1,
            columns: vec!["id".into()],
            checksum: String::new(),
        };

        let error = import_sqlite_table(
            &mut conn,
            "rejected",
            &row_path,
            &metadata,
            true,
            networking_bandwidth_v94::SCHEMA_VERSION,
        )
        .await
        .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("required target columns: required")
        );

        import_sqlite_table(
            &mut conn,
            "accepted",
            &row_path,
            &metadata,
            true,
            networking_bandwidth_v94::SCHEMA_VERSION,
        )
        .await
        .unwrap();
        let restored: (Option<String>, String) =
            sqlx::query_as("SELECT optional, defaulted FROM accepted WHERE id = 1")
                .fetch_one(&mut conn)
                .await
                .unwrap();
        assert_eq!(restored, (None, "default".into()));
    }

    #[tokio::test]
    async fn sqlite_sequence_repair_uses_the_restored_row_floor() {
        let mut conn = sqlx::SqliteConnection::connect("sqlite::memory:")
            .await
            .unwrap();
        sqlx::query(
            "CREATE TABLE sequenced (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                value TEXT NOT NULL
             )",
        )
        .execute(&mut conn)
        .await
        .unwrap();
        sqlx::query("INSERT INTO sequenced (id, value) VALUES (100, 'old')")
            .execute(&mut conn)
            .await
            .unwrap();
        sqlx::query("DELETE FROM sequenced")
            .execute(&mut conn)
            .await
            .unwrap();
        sqlx::query("INSERT INTO sequenced (id, value) VALUES (7, 'restored')")
            .execute(&mut conn)
            .await
            .unwrap();

        repair_sqlite_sequences(&mut conn).await.unwrap();
        sqlx::query("INSERT INTO sequenced (value) VALUES ('next')")
            .execute(&mut conn)
            .await
            .unwrap();

        let next: i64 = sqlx::query_scalar("SELECT id FROM sequenced WHERE value = 'next'")
            .fetch_one(&mut conn)
            .await
            .unwrap();
        assert_eq!(next, 8);
    }

    // A bundle carries an archived history entry (its stamp, totals and the
    // record of its files) and a finished job's download summary, and an
    // import restores them as they were.
    #[test]
    fn an_archived_entry_and_a_download_summary_round_trip_through_a_bundle() {
        use crate::history::output_files::{OutputFile, OutputFileListing};
        use crate::history::queries::SentFiles;
        use crate::jobs::download_summary::{DOWNLOAD_SUMMARY_VERSION, DownloadSummary, Layout};
        use crate::persistence::sql_runtime::{SqlArg, SqlRuntime};
        use crate::{JobHistoryRow, JobId};

        let source = Database::open_in_memory().unwrap();
        source
            .insert_job_history(&JobHistoryRow {
                output_share: None,
                failure: None,
                job_id: 77,
                job_hash: None,
                name: "lantern".into(),
                status: crate::jobs::model::HistoryStatus::Complete,
                failure_cause: None,
                error_message: None,
                total_bytes: 30,
                downloaded_bytes: 30,
                optional_recovery_bytes: 0,
                optional_recovery_downloaded_bytes: 0,
                failed_bytes: 0,
                health: 1000,
                category: None,
                output_dir: Some("/data/complete/lantern".into()),
                nzb_path: None,
                created_at: 1,
                completed_at: 2,
                metadata: Default::default(),
                server_attribution: None,
                archived_at: None,
                protocol: crate::jobs::Protocol::Nzb,
            })
            .unwrap();
        let summary = DownloadSummary {
            version: DOWNLOAD_SUMMARY_VERSION,
            layout: Some(Layout::Plain),
            ..DownloadSummary::default()
        };
        let json = summary.to_storage_json().unwrap();
        let datastore = source.datastore();
        source
            .run_sql_blocking(async move {
                SqlRuntime::run_in_transaction(
                    &datastore,
                    weaver_server_db::persistence::WriteLabel::Test,
                    |tx| {
                        let json = json.clone();
                        Box::pin(async move {
                            tx.execute(
                                "UPDATE job_history SET download_summary = {} WHERE job_id = 77",
                                &[SqlArg::Text(json)],
                            )
                            .await?;
                            Ok(())
                        })
                    },
                )
                .await
            })
            .unwrap();
        let listing = OutputFileListing {
            files: vec![
                OutputFile {
                    rel_path: "lantern.mkv".into(),
                    name: "lantern.mkv".into(),
                    size_bytes: 20,
                },
                OutputFile {
                    rel_path: "Sample/sample.mkv".into(),
                    name: "sample.mkv".into(),
                    size_bytes: 6,
                },
            ],
            total_count: 3,
            total_bytes: 30,
        };
        source
            .record_archived_history_files(&[(JobId(77), listing)])
            .unwrap();
        source
            .stamp_history_archived(&[JobId(77)], 1_800_000_000)
            .unwrap();

        source
            .run_sql_blocking_read({
                let datastore = source.datastore();
                async move {
                    SqlRuntime::execute(
                        datastore.write_exec(),
                        "INSERT INTO job_sent_files (job_id, ordinal, rel_path, size_bytes)
                         VALUES (77, 0, 'Sample/sample.mkv', 6), (77, 1, 'lantern.mkv', 20)",
                        &[],
                    )
                    .await?;
                    Ok(())
                }
            })
            .unwrap();

        let archive = source.export_logical_backup().unwrap();
        let tables = archive.staging.path().join("tables");
        assert_eq!(archive.tables["job_history_archived_files"].rows, 2);
        assert_eq!(archive.tables["job_sent_files"].rows, 2);

        let target = Database::open_in_memory().unwrap();
        target
            .import_logical_backup(&tables, &archive.tables, archive.schema_version)
            .unwrap();
        let state = target
            .list_job_history_file_states(&[JobId(77)])
            .unwrap()
            .remove(&JobId(77))
            .unwrap();
        assert_eq!(state.archived_at, Some(1_800_000_000));
        assert_eq!(state.archived_file_count, Some(3));
        assert_eq!(state.archived_file_bytes, Some(30));
        assert_eq!(
            target.list_archived_history_files(77, 0, 10).unwrap(),
            source.list_archived_history_files(77, 0, 10).unwrap()
        );
        assert_eq!(
            target.list_archived_history_files(77, 0, 10).unwrap().len(),
            2
        );
        let sent = target.list_sent_files(77, SentFiles::All, 0, 10).unwrap();
        assert_eq!(sent.len(), 2);
        assert_eq!(
            sent,
            source.list_sent_files(77, SentFiles::All, 0, 10).unwrap()
        );
        assert_eq!(
            target.history_download_summary(JobId(77)).unwrap(),
            Some(summary)
        );
    }
}
