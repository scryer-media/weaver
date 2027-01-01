// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use crate::jobs::queries::JobsQueries;
use std::path::{Path, PathBuf};
use weaver_server_db::persistence::WriteLabel;
use weaver_server_db::persistence::connection::Database as SqlDatabase;
use weaver_server_db::persistence::store_fault::{BackupStoreFault, CopyDirection, MigrationFault};

use sqlx::postgres::{PgPool, PgRow};
use sqlx::sqlite::{SqliteConnectOptions, SqliteConnection, SqliteRow};
use sqlx::{
    Acquire, AssertSqlSafe, Column, ConnectOptions, Postgres, QueryBuilder, Row, Sqlite,
    Transaction, TypeInfo,
};

use crate::StateError;
use crate::persistence::Database;
use crate::persistence::sql_runtime::{SqlConn, SqlRuntime, StoreDatastore};
use crate::schema_migrations::history_attributes_v159;
use crate::schema_migrations::history_search_key_v88::{
    HistoryAttributesAt, fill_history_search_columns,
};
use crate::schema_migrations::stored_forms_v200;

pub mod archive;
pub mod automatic;
pub mod catalog;
pub mod logical;
pub use logical::OperationsBackupLogicalInternalQueries;
pub mod permissions;
mod restore;
pub use restore::job_info_from_history;
mod upgrade;
pub use self::logical::TablePartMetadata;
pub use upgrade::{LAST_VERSION, record_started_version_for};

#[doc(hidden)]
pub fn create_backup_temp_dir() -> Result<tempfile::TempDir, std::io::Error> {
    let directory = tempfile::tempdir()?;
    permissions::set_directory_owner_only(directory.path())?;
    Ok(directory)
}

pub const LEGACY_V1_STABLE_TABLES: &[&str] = &[
    "schema_version",
    "settings",
    "servers",
    "proxy_profiles",
    "proxy_routes",
    "server_download_usage",
    "categories",
    "api_keys",
    "job_history",
    "job_history_attributes",
    "job_events",
    "bandwidth_usage_minute_buckets",
    "rss_feeds",
    "rss_rules",
    "rss_feed_attributes",
    "rss_rule_attributes",
    "rss_seen_items",
];

const LEGACY_V1_CLEAR_IMPORT_TABLES: &[&str] = &[
    "proxy_routes",
    "proxy_pools",
    "proxy_profiles",
    "metrics_history_chunks",
    "rss_seen_items",
    "rss_rule_attributes",
    "rss_feed_attributes",
    "rss_rules",
    "rss_feeds",
    "integration_events",
    "job_events",
    "job_history_attributes",
    "job_history",
    "api_keys",
    "bandwidth_usage_minute_buckets",
    "categories",
    "server_download_usage",
    "servers",
    "smb_shares",
    "settings",
];

const MIGRATION_LEDGER_TABLE: &str = "_sqlx_migrations";

// The history attributes a restore leaves out: those a diagnostics bundle
// marks its jobs with.
const UNRESTORED_HISTORY_ATTRIBUTES: &str = "key IN (
        '__weaver_diagnostic_source_job_id',
        '__weaver_diagnostic_include_server_hostnames'
    )";

#[derive(Debug, Clone)]
pub struct StableStateExport {
    pub schema_version: i64,
    pub included_tables: Vec<String>,
    pub max_job_id: u64,
}

fn db_err(e: impl Into<weaver_server_db::persistence::StoreFault>) -> StateError {
    StateError::Database(e.into())
}

async fn table_has_column(
    conn: &mut SqliteConnection,
    schema: &'static str,
    table: &'static str,
    column: &'static str,
) -> Result<bool, StateError> {
    let sql = format!("PRAGMA {schema}.table_info({table})");
    let rows = sqlx::query(AssertSqlSafe(sql.as_str()))
        .fetch_all(conn)
        .await
        .map_err(db_err)?;
    for row in rows {
        let name: String = row.try_get("name").map_err(db_err)?;
        if name == column {
            return Ok(true);
        }
    }
    Ok(false)
}

// The statements that give a bundle from before the RSS attribute tables
// those tables, filled from the JSON lists on its feeds and rules: each
// list's key and value pairs as rows, in order, any other element passed
// over, and text that is not a list as none, as the migration carries it. A
// bundle that has the tables needs none.
async fn legacy_rss_attributes_sql(
    conn: &mut SqliteConnection,
    schema: &'static str,
) -> Result<String, StateError> {
    let mut sql = String::new();
    for (target, owner, table, column) in [
        (
            "rss_feed_attributes",
            "feed_id",
            "rss_feeds",
            "default_metadata",
        ),
        ("rss_rule_attributes", "rule_id", "rss_rules", "metadata"),
    ] {
        if table_has_column(conn, schema, target, owner).await? {
            continue;
        }
        sql.push_str(&format!(
            "CREATE TABLE {schema}.{target} (
                 {owner} INTEGER NOT NULL,
                 position INTEGER NOT NULL,
                 key TEXT NOT NULL,
                 value TEXT NOT NULL,
                 PRIMARY KEY ({owner}, position)
             );"
        ));
        if table_has_column(conn, schema, table, column).await? {
            sql.push_str(&format!(
                "INSERT INTO {schema}.{target} ({owner}, position, key, value)
                 SELECT o.id,
                        ROW_NUMBER() OVER (PARTITION BY o.id ORDER BY CAST(a.key AS INTEGER)) - 1,
                        json_extract(a.value, '$[0]'), json_extract(a.value, '$[1]')
                   FROM {schema}.{table} o,
                        json_each(CASE WHEN json_valid(o.{column}) THEN o.{column} ELSE '[]' END) a
                  WHERE o.{column} IS NOT NULL
                    AND json_valid(o.{column})
                    AND json_type(o.{column}) = 'array'
                    AND json_type(a.value) = 'array'
                    AND json_array_length(a.value) = 2
                    AND json_type(a.value, '$[0]') = 'text'
                    AND json_type(a.value, '$[1]') = 'text';"
            ));
        }
    }
    Ok(sql)
}

#[expect(
    clippy::disallowed_methods,
    reason = "writer gate: writes a backup file on its own connection, never the live database"
)]
async fn copy_stable_tables_to_backup(
    snapshot_path: PathBuf,
    dest: PathBuf,
) -> Result<(), StateError> {
    let snapshot_path_str = snapshot_path.to_string_lossy().to_string();
    let mut export_conn = SqliteConnectOptions::new()
        .filename(&dest)
        .create_if_missing(true)
        .connect()
        .await
        .map_err(db_err)?;
    sqlx::query("ATTACH DATABASE ? AS src")
        .bind(&snapshot_path_str)
        .execute(&mut export_conn)
        .await
        .map_err(db_err)?;

    create_backup_table_schema(&mut export_conn).await?;

    for table in LEGACY_V1_STABLE_TABLES
        .iter()
        .copied()
        .chain(std::iter::once(MIGRATION_LEDGER_TABLE))
    {
        let sql = format!("INSERT INTO {table} SELECT * FROM src.{table}");
        sqlx::raw_sql(AssertSqlSafe(sql.as_str()))
            .execute(&mut export_conn)
            .await
            .map_err(db_err)?;
    }
    create_backup_indexes(&mut export_conn).await?;

    sqlx::raw_sql("DETACH DATABASE src")
        .execute(&mut export_conn)
        .await
        .map_err(db_err)?;
    sqlx::query("PRAGMA wal_checkpoint(TRUNCATE)")
        .execute(&mut export_conn)
        .await
        .map_err(db_err)?;
    sqlx::Connection::close(export_conn).await.map_err(db_err)?;
    Ok(())
}

#[expect(
    clippy::disallowed_methods,
    reason = "writer gate: Postgres, no writer gate"
)]
async fn copy_postgres_stable_tables_to_backup(
    pool: PgPool,
    dest: PathBuf,
) -> Result<(), StateError> {
    // Use Weaver's SQLite migrations to create the portable interchange schema.
    // The destination may already exist as an empty temporary file.
    let template = Database::open(&dest)?;
    template.close()?;

    let mut conn = SqliteConnectOptions::new()
        .filename(&dest)
        .connect()
        .await
        .map_err(db_err)?;
    let mut tx = conn.begin().await.map_err(db_err)?;

    for table in LEGACY_V1_CLEAR_IMPORT_TABLES {
        let sql = format!("DELETE FROM {table}");
        sqlx::raw_sql(AssertSqlSafe(sql.as_str()))
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
    }
    sqlx::raw_sql("DELETE FROM schema_version")
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

    for table in LEGACY_V1_STABLE_TABLES {
        let select = format!("SELECT * FROM {table}");
        let rows: Vec<PgRow> = sqlx::query(AssertSqlSafe(select.as_str()))
            .fetch_all(&pool)
            .await
            .map_err(db_err)?;
        for row in rows {
            let columns = row.columns();
            let mut builder = QueryBuilder::<Sqlite>::new(format!("INSERT INTO {table} ("));
            {
                let mut names = builder.separated(", ");
                for column in columns {
                    names.push(column.name());
                }
            }
            builder.push(") VALUES (");
            {
                let mut values = builder.separated(", ");
                for (index, column) in columns.iter().enumerate() {
                    match column.type_info().name() {
                        "BOOL" => {
                            values
                                .push_bind(row.try_get::<Option<bool>, _>(index).map_err(db_err)?);
                        }
                        "INT2" => {
                            values.push_bind(row.try_get::<Option<i16>, _>(index).map_err(db_err)?);
                        }
                        "INT4" => {
                            values.push_bind(row.try_get::<Option<i32>, _>(index).map_err(db_err)?);
                        }
                        "INT8" => {
                            values.push_bind(row.try_get::<Option<i64>, _>(index).map_err(db_err)?);
                        }
                        "FLOAT4" => {
                            values.push_bind(row.try_get::<Option<f32>, _>(index).map_err(db_err)?);
                        }
                        "FLOAT8" => {
                            values.push_bind(row.try_get::<Option<f64>, _>(index).map_err(db_err)?);
                        }
                        "BYTEA" => {
                            values.push_bind(
                                row.try_get::<Option<Vec<u8>>, _>(index).map_err(db_err)?,
                            );
                        }
                        "JSON" | "JSONB" => {
                            let value = row
                                .try_get::<Option<serde_json::Value>, _>(index)
                                .map_err(db_err)?
                                .map(|value| value.to_string());
                            values.push_bind(value);
                        }
                        "TEXT" | "VARCHAR" | "BPCHAR" | "NAME" => {
                            values.push_bind(
                                row.try_get::<Option<String>, _>(index).map_err(db_err)?,
                            );
                        }
                        kind => {
                            return Err(StateError::from(BackupStoreFault::ColumnType {
                                direction: CopyDirection::Backup,
                                kind: kind.to_owned(),
                                table: table.to_string(),
                                column: column.name().to_owned(),
                            }));
                        }
                    }
                }
            }
            builder.push(")");
            builder.build().execute(&mut *tx).await.map_err(db_err)?;
        }
    }

    tx.commit().await.map_err(db_err)?;
    sqlx::query("PRAGMA wal_checkpoint(TRUNCATE)")
        .execute(&mut conn)
        .await
        .map_err(db_err)?;
    sqlx::Connection::close(conn).await.map_err(db_err)?;
    Ok(())
}

#[derive(Debug)]
struct PostgresColumn {
    name: String,
    data_type: String,
}

async fn postgres_columns(
    tx: &mut Transaction<'_, Postgres>,
    table: &str,
) -> Result<Vec<PostgresColumn>, StateError> {
    let rows = sqlx::query(
        "SELECT column_name, data_type
           FROM information_schema.columns
          WHERE table_schema = current_schema()
            AND table_name = $1
          ORDER BY ordinal_position",
    )
    .bind(table)
    .fetch_all(&mut **tx)
    .await
    .map_err(db_err)?;
    rows.into_iter()
        .map(|row| {
            Ok(PostgresColumn {
                name: row.try_get("column_name").map_err(db_err)?,
                data_type: row.try_get("data_type").map_err(db_err)?,
            })
        })
        .collect()
}

#[expect(
    clippy::disallowed_methods,
    reason = "writer gate: Postgres, no writer gate"
)]
async fn import_stable_state_to_postgres(pool: PgPool, src: PathBuf) -> Result<(), StateError> {
    let mut source = SqliteConnectOptions::new()
        .filename(src)
        .connect()
        .await
        .map_err(db_err)?;
    history_attributes_v159::carry_bundle(&mut source, "main").await?;
    sqlx::raw_sql(AssertSqlSafe(
        format!("DELETE FROM job_history_attributes WHERE {UNRESTORED_HISTORY_ATTRIBUTES}")
            .as_str(),
    ))
    .execute(&mut source)
    .await
    .map_err(db_err)?;
    let rss_attributes = legacy_rss_attributes_sql(&mut source, "main").await?;
    if !rss_attributes.is_empty() {
        sqlx::raw_sql(AssertSqlSafe(rss_attributes.as_str()))
            .execute(&mut source)
            .await
            .map_err(db_err)?;
    }
    let mut tx = pool.begin().await.map_err(db_err)?;

    for table in LEGACY_V1_CLEAR_IMPORT_TABLES {
        let sql = format!("DELETE FROM {table}");
        sqlx::raw_sql(AssertSqlSafe(sql.as_str()))
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
    }
    sqlx::raw_sql(CLEAR_HISTORY_NZBS_SQL)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

    for table in LEGACY_V1_STABLE_TABLES {
        if *table == "schema_version" {
            continue;
        }

        let mut columns = postgres_columns(&mut tx, table).await?;
        // A legacy bundle may predate the stored release name and search
        // key; they are filled from each row's name and metadata once the
        // rows are in.
        if *table == "job_history" {
            columns.retain(|column| !matches!(column.name.as_str(), "release_name" | "search_key"));
        }
        // A legacy import never gives a server leave to post, as the SQLite
        // import does not: the column keeps its default, off.
        if *table == "servers" {
            columns.retain(|column| column.name != "posting_allowed");
        }
        if columns.is_empty() {
            return Err(StateError::from(BackupStoreFault::TargetTableMissing(
                table.to_string(),
            )));
        }
        let column_names = columns
            .iter()
            .map(|column| column.name.as_str())
            .collect::<Vec<_>>()
            .join(", ");
        let select = format!("SELECT {column_names} FROM {table}");
        let rows: Vec<SqliteRow> = sqlx::query(AssertSqlSafe(select.as_str()))
            .fetch_all(&mut source)
            .await
            .map_err(db_err)?;

        for row in rows {
            let mut builder = QueryBuilder::<Postgres>::new(format!(
                "INSERT INTO {table} ({column_names}) VALUES ("
            ));
            {
                let mut values = builder.separated(", ");
                for column in &columns {
                    // Legacy v1 bundles predate the script model, so a restored
                    // history row carries no script results and no summary.
                    if *table == "job_history" && column.name == "post_processing_summary" {
                        values.push_bind(Some("not_run".to_string()));
                        continue;
                    }

                    match column.data_type.as_str() {
                        "boolean" => {
                            values.push_bind(
                                row.try_get::<Option<bool>, _>(column.name.as_str())
                                    .map_err(db_err)?,
                            );
                        }
                        "smallint" => {
                            let value = row
                                .try_get::<Option<i64>, _>(column.name.as_str())
                                .map_err(db_err)?
                                .map(i16::try_from)
                                .transpose()
                                .map_err(db_err)?;
                            values.push_bind(value);
                        }
                        "integer" => {
                            let value = row
                                .try_get::<Option<i64>, _>(column.name.as_str())
                                .map_err(db_err)?
                                .map(i32::try_from)
                                .transpose()
                                .map_err(db_err)?;
                            values.push_bind(value);
                        }
                        "bigint" => {
                            values.push_bind(
                                row.try_get::<Option<i64>, _>(column.name.as_str())
                                    .map_err(db_err)?,
                            );
                        }
                        "real" => {
                            values.push_bind(
                                row.try_get::<Option<f32>, _>(column.name.as_str())
                                    .map_err(db_err)?,
                            );
                        }
                        "double precision" => {
                            values.push_bind(
                                row.try_get::<Option<f64>, _>(column.name.as_str())
                                    .map_err(db_err)?,
                            );
                        }
                        "bytea" => {
                            values.push_bind(
                                row.try_get::<Option<Vec<u8>>, _>(column.name.as_str())
                                    .map_err(db_err)?,
                            );
                        }
                        "json" | "jsonb" => {
                            #[cfg_attr(
                                dylint_lib = "direct_json",
                                allow(direct_json, reason = "a negative zero is kept")
                            )]
                            let value = row
                                .try_get::<Option<String>, _>(column.name.as_str())
                                .map_err(db_err)?
                                .map(|raw| serde_json::from_str::<serde_json::Value>(&raw))
                                .transpose()
                                .map_err(db_err)?;
                            values.push_bind(value);
                        }
                        "text" | "character varying" | "character" => {
                            values.push_bind(
                                row.try_get::<Option<String>, _>(column.name.as_str())
                                    .map_err(db_err)?,
                            );
                        }
                        kind => {
                            return Err(StateError::from(BackupStoreFault::ColumnType {
                                direction: CopyDirection::Restore,
                                kind: kind.to_owned(),
                                table: table.to_string(),
                                column: column.name.clone(),
                            }));
                        }
                    }
                }
            }
            builder.push(")");
            builder.build().execute(&mut *tx).await.map_err(db_err)?;
        }
    }
    copy_legacy_history_nzbs_to_postgres(&mut source, &mut tx).await?;
    fill_history_search_columns(
        &mut SqlConn::Postgres(&mut tx),
        HistoryAttributesAt::AttributeRows,
    )
    .await?;
    // Such an archive can carry the values migration 200 rewrites.
    stored_forms_v200::store_one_form(
        &mut SqlConn::Postgres(&mut tx),
        jiff::Timestamp::now().as_second(),
    )
    .await?;

    for (table, column) in [
        ("api_keys", "id"),
        ("job_events", "id"),
        ("rss_feeds", "id"),
        ("rss_rules", "id"),
    ] {
        let sql = format!(
            "SELECT setval(pg_get_serial_sequence('{table}', '{column}'),
                           COALESCE(MAX({column}), 1), COUNT(*) > 0)
               FROM {table}"
        );
        sqlx::query(AssertSqlSafe(sql.as_str()))
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
    }

    tx.commit().await.map_err(db_err)?;
    Ok(())
}

// The stored NZBs of finished jobs, which the history clear above leaves
// behind in their own table.
const CLEAR_HISTORY_NZBS_SQL: &str =
    "DELETE FROM job_nzbs WHERE job_id NOT IN (SELECT job_id FROM active_jobs)";

// A legacy bundle keeps a finished job's stored NZB on its history row; it is
// restored to `job_nzbs`, a few jobs at a time so no read holds them all.
#[expect(
    clippy::disallowed_methods,
    reason = "writer gate: Postgres, no writer gate"
)]
async fn copy_legacy_history_nzbs_to_postgres(
    source: &mut SqliteConnection,
    tx: &mut sqlx::Transaction<'_, Postgres>,
) -> Result<(), StateError> {
    const BATCH: i64 = 32;
    if !table_has_column(source, "main", "job_history", "nzb_zstd").await? {
        return Ok(());
    }
    let mut after = i64::MIN;
    loop {
        let rows: Vec<(i64, Vec<u8>)> = sqlx::query_as(
            "SELECT job_id, nzb_zstd FROM job_history
              WHERE job_id > ? AND nzb_zstd IS NOT NULL ORDER BY job_id LIMIT ?",
        )
        .bind(after)
        .bind(BATCH)
        .fetch_all(&mut *source)
        .await
        .map_err(db_err)?;
        let Some(last) = rows.last().map(|(job_id, _)| *job_id) else {
            return Ok(());
        };
        let mut builder = QueryBuilder::<Postgres>::new("INSERT INTO job_nzbs (job_id, nzb_zstd) ");
        builder.push_values(rows, |mut values, (job_id, nzb)| {
            values.push_bind(job_id).push_bind(nzb);
        });
        builder.build().execute(&mut **tx).await.map_err(db_err)?;
        after = last;
    }
}

#[expect(
    clippy::disallowed_methods,
    reason = "writer gate: writes a backup file on its own connection, never the live database"
)]
async fn create_backup_table_schema(conn: &mut SqliteConnection) -> Result<(), StateError> {
    for table in LEGACY_V1_STABLE_TABLES
        .iter()
        .copied()
        .chain(std::iter::once(MIGRATION_LEDGER_TABLE))
    {
        let create_sql: String = sqlx::query_scalar(
            "SELECT sql
               FROM src.sqlite_master
              WHERE type = 'table'
                AND name = ?",
        )
        .bind(table)
        .fetch_optional(&mut *conn)
        .await
        .map_err(db_err)?
        .ok_or_else(|| StateError::from(BackupStoreFault::SourceTableMissing(table.to_string())))?;
        sqlx::raw_sql(AssertSqlSafe(create_sql.as_str()))
            .execute(&mut *conn)
            .await
            .map_err(db_err)?;
    }
    Ok(())
}

#[expect(
    clippy::disallowed_methods,
    reason = "writer gate: writes a backup file on its own connection, never the live database"
)]
async fn create_backup_indexes(conn: &mut SqliteConnection) -> Result<(), StateError> {
    for table in LEGACY_V1_STABLE_TABLES
        .iter()
        .copied()
        .chain(std::iter::once(MIGRATION_LEDGER_TABLE))
    {
        let rows = sqlx::query(
            "SELECT sql
               FROM src.sqlite_master
              WHERE type = 'index'
                AND tbl_name = ?
                AND sql IS NOT NULL
              ORDER BY name",
        )
        .bind(table)
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;
        for row in rows {
            let create_sql: String = row.try_get("sql").map_err(db_err)?;
            sqlx::raw_sql(AssertSqlSafe(create_sql.as_str()))
                .execute(&mut *conn)
                .await
                .map_err(db_err)?;
        }
    }
    Ok(())
}

pub trait OperationsBackupQueries {
    fn schema_version(&self) -> Result<i64, StateError>;
    fn restore_target_is_pristine(&self) -> Result<bool, StateError>;
    fn export_stable_state(&self, dest: &Path) -> Result<StableStateExport, StateError>;
    fn import_stable_state(&self, src: &Path) -> Result<(), StateError>;
}

impl OperationsBackupQueries for SqlDatabase {
    fn schema_version(&self) -> Result<i64, StateError> {
        let datastore = self.datastore();
        self.run_sql_blocking_read(async move {
            SqlRuntime::fetch_optional(
                datastore.read_exec(),
                "SELECT version FROM schema_version LIMIT 1",
                &[],
            )
            .await?
            .ok_or_else(|| StateError::from(MigrationFault::NoSchemaVersion))?
            .i64("version")
        })
    }

    fn restore_target_is_pristine(&self) -> Result<bool, StateError> {
        let datastore = self.datastore();
        self.run_sql_blocking_read(async move {
            for entry in catalog::BACKUP_TABLE_CATALOG {
                let query = match entry.restore_target_policy {
                    catalog::RestoreTargetPolicy::Replace => continue,
                    catalog::RestoreTargetPolicy::RequireEmpty => format!(
                        "SELECT COUNT(*) AS count FROM {}",
                        catalog::quote_identifier(entry.table)
                    ),
                    catalog::RestoreTargetPolicy::RequireZeroUsage => format!(
                        "SELECT COUNT(*) AS count
                           FROM {}
                          WHERE lifetime_bytes != 0 OR quota_baseline_bytes != 0",
                        catalog::quote_identifier(entry.table)
                    ),
                };
                let count = SqlRuntime::fetch_optional(datastore.read_exec(), &query, &[])
                    .await?
                    .map(|row| row.i64("count"))
                    .transpose()?
                    .unwrap_or(0);
                if count > 0 {
                    return Ok(false);
                }
            }
            Ok(true)
        })
    }

    #[expect(
        clippy::disallowed_methods,
        reason = "writer gate: runs under run_serialized_sqlite_connection, which holds the gate"
    )]
    fn export_stable_state(&self, dest: &Path) -> Result<StableStateExport, StateError> {
        let datastore = self.datastore();
        let schema_version = self.schema_version()?;
        let max_job_id = self.max_job_id_all()?;
        match datastore {
            datastore @ StoreDatastore::Sqlite { .. } => {
                let snapshot_dir = tempfile::tempdir().map_err(db_err)?;
                let snapshot_path = snapshot_dir.path().join("snapshot.db");
                let snapshot_path_str = snapshot_path.to_string_lossy().to_string();

                self.run_sql_blocking_local({
                    let snapshot_path_str = snapshot_path_str.clone();
                    move || async move {
                        SqlRuntime::run_serialized_sqlite_connection(
                            &datastore,
                            WriteLabel::ExportStableStateVacuumInto,
                            move |mut conn| {
                                let snapshot_path_str = snapshot_path_str.clone();
                                async move {
                                    sqlx::query("VACUUM INTO ?")
                                        .bind(&snapshot_path_str)
                                        .execute(&mut *conn)
                                        .await
                                        .map_err(db_err)?;
                                    Ok(())
                                }
                            },
                        )
                        .await
                    }
                })?;

                self.run_sql_blocking_local({
                    let snapshot_path = snapshot_path.clone();
                    let dest = dest.to_path_buf();
                    move || async move { copy_stable_tables_to_backup(snapshot_path, dest).await }
                })?;
            }
            StoreDatastore::Postgres { pool } => {
                let dest = dest.to_path_buf();
                self.run_sql_blocking_read(copy_postgres_stable_tables_to_backup(pool, dest))?;
            }
        }

        Ok(StableStateExport {
            schema_version,
            included_tables: LEGACY_V1_STABLE_TABLES
                .iter()
                .map(|t| (*t).to_string())
                .collect(),
            max_job_id,
        })
    }

    #[expect(
        clippy::disallowed_methods,
        reason = "writer gate: runs under run_serialized_sqlite_connection, which holds the gate"
    )]
    fn import_stable_state(&self, src: &Path) -> Result<(), StateError> {
        let src_path = src.to_string_lossy().to_string();
        let datastore = self.datastore();
        if let StoreDatastore::Postgres { pool } = datastore {
            let src = src.to_path_buf();
            return self.run_sql_blocking_read(import_stable_state_to_postgres(pool, src));
        }
        let datastore = self.datastore();
        self.run_sql_blocking_local(move || async move {
            SqlRuntime::run_serialized_sqlite_connection(
                &datastore,
                WriteLabel::ImportStableState,
                move |mut conn| {
                    let src_path = src_path.clone();
                    async move {
                        sqlx::query("ATTACH DATABASE ? AS src")
                            .bind(&src_path)
                            .execute(&mut *conn)
                            .await
                            .map_err(db_err)?;

                        let import_result = async {
                            history_attributes_v159::carry_bundle(&mut conn, "src").await?;
                            let rss_attributes =
                                legacy_rss_attributes_sql(&mut conn, "src").await?;
                            if !rss_attributes.is_empty() {
                                sqlx::raw_sql(AssertSqlSafe(rss_attributes.as_str()))
                                    .execute(&mut *conn)
                                    .await
                                    .map_err(db_err)?;
                            }
                            let src_optional_recovery_bytes = if table_has_column(
                                &mut conn,
                                "src",
                                "job_history",
                                "optional_recovery_bytes",
                            )
                            .await?
                            {
                                "optional_recovery_bytes"
                            } else {
                                "0"
                            };
                            let src_optional_recovery_downloaded_bytes = if table_has_column(
                                &mut conn,
                                "src",
                                "job_history",
                                "optional_recovery_downloaded_bytes",
                            )
                            .await?
                            {
                                "optional_recovery_downloaded_bytes"
                            } else {
                                "0"
                            };
                            let src_job_hash = if table_has_column(
                                &mut conn,
                                "src",
                                "job_history",
                                "job_hash",
                            )
                            .await?
                            {
                                "job_hash"
                            } else {
                                "NULL"
                            };
                            // Legacy v1 bundles predate the script model, so a
                            // restored history row starts with no summary.
                            let src_post_processing_summary = "'not_run'";
                            // A bundle taken before per-job server attribution
                            // existed has no such column; its rows restore with
                            // no attribution rather than failing the import.
                            let src_server_attribution = if table_has_column(
                                &mut conn,
                                "src",
                                "job_history",
                                "server_attribution",
                            )
                            .await?
                            {
                                "server_attribution"
                            } else {
                                "NULL"
                            };
                            let src_server_backfill =
                                if table_has_column(&mut conn, "src", "servers", "backfill")
                                    .await?
                                {
                                    "backfill"
                                } else {
                                    "0"
                                };
                            let src_server_retention_days = if table_has_column(
                                &mut conn,
                                "src",
                                "servers",
                                "retention_days",
                            )
                            .await?
                            {
                                "retention_days"
                            } else {
                                "0"
                            };
                            let src_server_max_download_speed = if table_has_column(
                                &mut conn,
                                "src",
                                "servers",
                                "max_download_speed",
                            )
                            .await?
                            {
                                "max_download_speed"
                            } else {
                                "0"
                            };
                            let src_server_quota_enabled = if table_has_column(
                                &mut conn,
                                "src",
                                "servers",
                                "download_quota_enabled",
                            )
                            .await?
                            {
                                "download_quota_enabled"
                            } else {
                                "0"
                            };
                            let src_server_quota_limit = if table_has_column(
                                &mut conn,
                                "src",
                                "servers",
                                "download_quota_limit_bytes",
                            )
                            .await?
                            {
                                "download_quota_limit_bytes"
                            } else {
                                "0"
                            };
                            let src_server_quota_period = if table_has_column(
                                &mut conn,
                                "src",
                                "servers",
                                "download_quota_period",
                            )
                            .await?
                            {
                                "download_quota_period"
                            } else {
                                "'one_time'"
                            };
                            let src_server_quota_reset_time = if table_has_column(
                                &mut conn,
                                "src",
                                "servers",
                                "download_quota_reset_time_minutes_local",
                            )
                            .await?
                            {
                                "download_quota_reset_time_minutes_local"
                            } else {
                                "0"
                            };
                            let src_server_quota_weekday = if table_has_column(
                                &mut conn,
                                "src",
                                "servers",
                                "download_quota_weekly_reset_weekday",
                            )
                            .await?
                            {
                                "download_quota_weekly_reset_weekday"
                            } else {
                                "'mon'"
                            };
                            let src_server_quota_month_day = if table_has_column(
                                &mut conn,
                                "src",
                                "servers",
                                "download_quota_monthly_reset_day",
                            )
                            .await?
                            {
                                "download_quota_monthly_reset_day"
                            } else {
                                "1"
                            };
                            let src_server_tls_ca_cert =
                                if table_has_column(&mut conn, "src", "servers", "tls_ca_cert")
                                    .await?
                                {
                                    "tls_ca_cert"
                                } else {
                                    "NULL"
                                };
                            let src_server_tls_name_mismatch_certificate_der = if table_has_column(
                                &mut conn,
                                "src",
                                "servers",
                                "tls_name_mismatch_certificate_der",
                            )
                            .await?
                            {
                                "tls_name_mismatch_certificate_der"
                            } else {
                                "NULL"
                            };
                            let src_bandwidth_metered = if table_has_column(
                                &mut conn,
                                "src",
                                "bandwidth_usage_minute_buckets",
                                "metered",
                            )
                            .await?
                            {
                                "metered"
                            } else {
                                "1"
                            };
                            let src_has_server_download_usage = table_has_column(
                                &mut conn,
                                "src",
                                "server_download_usage",
                                "server_id",
                            )
                            .await?;
                            let import_server_download_usage = if src_has_server_download_usage {
                                "INSERT INTO server_download_usage
                                     (server_id, lifetime_bytes, quota_baseline_bytes,
                                      window_start_epoch_seconds, window_end_epoch_seconds,
                                      updated_at_epoch_seconds)
                                     SELECT server_id, lifetime_bytes, quota_baseline_bytes,
                                            window_start_epoch_seconds, window_end_epoch_seconds,
                                            updated_at_epoch_seconds
                                       FROM src.server_download_usage;"
                            } else {
                                ""
                            };
                            let mut tx = conn.begin().await.map_err(db_err)?;
                            // Qualify the target while the source archive is attached.
                            for table in LEGACY_V1_CLEAR_IMPORT_TABLES {
                                let sql = format!("DELETE FROM main.{table}");
                                sqlx::raw_sql(AssertSqlSafe(sql.as_str()))
                                    .execute(&mut *tx)
                                    .await
                                    .map_err(db_err)?;
                            }
                            sqlx::raw_sql(CLEAR_HISTORY_NZBS_SQL)
                                .execute(&mut *tx)
                                .await
                                .map_err(db_err)?;

                            let import_sql = format!(
                                "INSERT INTO settings (key, value)
                                     SELECT key, value FROM src.settings;
                                 INSERT INTO servers
                                     (id, host, port, tls, username, password, connections, active,
                                      supports_pipelining, priority, backfill, retention_days,
                                      max_download_speed, download_quota_enabled,
                                      download_quota_limit_bytes, download_quota_period,
                                      download_quota_reset_time_minutes_local,
                                      download_quota_weekly_reset_weekday,
                                      download_quota_monthly_reset_day, tls_ca_cert,
                                      tls_name_mismatch_certificate_der)
                                     SELECT id, host, port, tls, username, password, connections, active,
                                            supports_pipelining, priority, {src_server_backfill},
                                            {src_server_retention_days}, {src_server_max_download_speed},
                                            {src_server_quota_enabled}, {src_server_quota_limit},
                                            {src_server_quota_period}, {src_server_quota_reset_time},
                                            {src_server_quota_weekday}, {src_server_quota_month_day},
                                            {src_server_tls_ca_cert},
                                            {src_server_tls_name_mismatch_certificate_der}
                                       FROM src.servers;
                                 {import_server_download_usage}
                                 INSERT INTO categories (id, name, dest_dir, aliases)
                                     SELECT id, name, dest_dir, aliases FROM src.categories;
                                 INSERT INTO api_keys (id, name, key_hash, scope, created_at, last_used_at)
                                     SELECT id, name, key_hash, scope, created_at, last_used_at FROM src.api_keys;
                                 INSERT INTO job_history
                                     (job_id, job_hash, name, status, error_message, total_bytes, downloaded_bytes,
                                      optional_recovery_bytes, optional_recovery_downloaded_bytes,
                                      failed_bytes, health, category, output_dir, nzb_path, created_at,
                                      completed_at, post_processing_summary,
                                      server_attribution)
                                     SELECT job_id, {src_job_hash}, name, status, error_message, total_bytes, downloaded_bytes,
                                            {src_optional_recovery_bytes}, {src_optional_recovery_downloaded_bytes},
                                            failed_bytes, health, category, output_dir, nzb_path, created_at, completed_at,
                                            {src_post_processing_summary},
                                            {src_server_attribution}
                                     FROM src.job_history;
                                 INSERT INTO job_history_attributes
                                     (job_id, position, key, value, public, completed_at)
                                     SELECT job_id, position, key, value, public, completed_at
                                       FROM src.job_history_attributes
                                      WHERE NOT ({UNRESTORED_HISTORY_ATTRIBUTES});
                                 INSERT INTO job_events (id, job_id, timestamp, kind, message, file_id)
                                     SELECT id, job_id, timestamp, kind, message, file_id FROM src.job_events;
                                 INSERT INTO bandwidth_usage_minute_buckets (bucket_epoch_minute, metered, payload_bytes)
                                     SELECT bucket_epoch_minute, {src_bandwidth_metered}, payload_bytes FROM src.bandwidth_usage_minute_buckets;
                                 INSERT INTO rss_feeds
                                     (id, name, url, enabled, poll_interval_secs, username, password, default_category, etag, last_modified, last_polled_at, last_success_at, last_error, last_fault, consecutive_failures)
                                     SELECT id, name, url, enabled, poll_interval_secs, username, password, default_category, etag, last_modified, last_polled_at, last_success_at, last_error, last_fault, consecutive_failures
                                     FROM src.rss_feeds;
                                 INSERT INTO rss_rules
                                     (id, feed_id, sort_order, enabled, action, title_regex, item_categories, min_size_bytes, max_size_bytes, category_override)
                                     SELECT id, feed_id, sort_order, enabled, action, title_regex, item_categories, min_size_bytes, max_size_bytes, category_override
                                     FROM src.rss_rules;
                                 INSERT INTO rss_feed_attributes (feed_id, position, key, value)
                                     SELECT feed_id, position, key, value FROM src.rss_feed_attributes;
                                 INSERT INTO rss_rule_attributes (rule_id, position, key, value)
                                     SELECT rule_id, position, key, value FROM src.rss_rule_attributes;
                                 INSERT INTO rss_seen_items
                                     (feed_id, item_id, item_title, published_at, size_bytes, decision, seen_at, job_id, item_url, error)
                                     SELECT feed_id, item_id, item_title, published_at, size_bytes, decision, seen_at, job_id, item_url, error
                                     FROM src.rss_seen_items;
                                 DELETE FROM sqlite_sequence;
                                 ",
                            );
                            sqlx::raw_sql(AssertSqlSafe(import_sql.as_str()))
                            .execute(&mut *tx)
                            .await
                            .map_err(db_err)?;
                            fill_history_search_columns(
                                &mut SqlConn::Sqlite(&mut tx),
                                HistoryAttributesAt::AttributeRows,
                            )
                            .await?;
                            // Such an archive can carry the values migration 200 rewrites.
                            stored_forms_v200::store_one_form(
                                &mut SqlConn::Sqlite(&mut tx),
                                jiff::Timestamp::now().as_second(),
                            )
                            .await?;

                            // Archives created before proxy routing omit these tables.
                            // Restore both together so a restricted consumer cannot lose its policy.
                            for (table, columns) in [
                                ("proxy_profiles", "id, config, password"),
                                ("proxy_routes", "consumer, policy"),
                            ] {
                                let exists: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM src.sqlite_master WHERE type = 'table' AND name = ?")
                                    .bind(table).fetch_one(&mut *tx).await.map_err(db_err)?;
                                if exists != 0 {
                                    let statement = format!("INSERT INTO main.{table} ({columns}) SELECT {columns} FROM src.{table}");
                                    sqlx::raw_sql(AssertSqlSafe(statement.as_str())).execute(&mut *tx).await.map_err(db_err)?;
                                }
                            }

                            tx.commit().await.map_err(db_err)?;
                            Ok::<(), StateError>(())
                        }
                        .await;

                        let detach_result = sqlx::raw_sql("DETACH DATABASE src")
                            .execute(&mut *conn)
                            .await
                            .map_err(db_err);
                        import_result?;
                        detach_result?;
                        Ok(())
                    }
                },
            )
            .await
        })
    }
}
