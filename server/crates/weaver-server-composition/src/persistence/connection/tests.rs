// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::test_schema::{connect_admin, create_postgres_test_schema, execute_schema_ddl};
use super::*;
use crate::bandwidth::persistence::BandwidthPersistenceQueries;
use crate::bandwidth::queries::BandwidthQueries;
use crate::history::cache::HistoryCacheQueries;
use crate::history::persistence::HistoryPersistenceInsertJobHistoryQueries;
use crate::history::queries::HistoryQueries;
use crate::history::timeline::HistoryTimelineQueries;
use crate::jobs::model::HistoryStatus;
use crate::jobs::persistence::JobsPersistenceInternalQueries;
use crate::jobs::persistence::JobsPersistenceQueries;
use crate::jobs::queries::JobsQueries;
use crate::jobs::repository::JobsRepositoryQueries;
use crate::operations::async_ops::OperationsAsyncOpsQueries;
use crate::operations::backup::OperationsBackupQueries;
use crate::operations::recovery::credentials::StoredCredentialQueries;
use crate::post_processing::instances::PostProcessingInstancesInternalQueries;
use crate::post_processing::instances::PostProcessingInstancesQueries;
use crate::post_processing::secrets::PostProcessingSecretsQueries;
use crate::post_processing::settings::PostProcessingSettingsQueries;
use crate::rss::RssPersistenceQueries;
use crate::rss::RssQueries;
use crate::servers::persistence::ServersPersistenceQueries;
use crate::servers::queries::ServersQueries;
use crate::servers::repository::ServersRepositoryQueries;
use crate::servers::tls_diagnostics::ServersTlsDiagnosticsQueries;
use crate::settings::persistence::SettingsPersistenceQueries;
use crate::settings::queries::SettingsQueries;
use crate::settings::service::SettingsServiceQueries;
use weaver_server_auth::auth::api_keys::AuthApiKeysQueries;
use weaver_server_base::security::CallerScope;
use weaver_server_db::persistence::WriteLabel;
use weaver_server_db::persistence::store_fault::NoRoom;
use weaver_server_db::persistence::store_fault::StoreFault;
use weaver_server_disk::store::Location;
use weaver_server_history::history::event_kind::StoredEventKind;
use weaver_server_settings::categories::queries::CategoriesQueries;

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::time::Duration;

use crate::bandwidth::QuotaWeekday;
use crate::persistence::database_target::DatabaseTarget;
use crate::persistence::sql_runtime::{SqlArg, SqlEngine, SqlRuntime, StoreDatastore};
use crate::rss::{RssFeedRow, RssRuleAction, RssRuleRow, RssSeenItemRow};
use crate::servers::ServerConfig;
use crate::settings::{Config, RetryOverrides};
use weaver_server_settings::categories::CategoryConfig;

fn fetch_i64(db: &Database, sql: &'static str, args: Vec<SqlArg>) -> i64 {
    let datastore = db.datastore();
    db.run_sql_blocking_read(async move {
        let row = SqlRuntime::fetch_optional(datastore.read_exec(), sql, &args)
            .await?
            .ok_or_else(|| StateError::Database(sqlx::Error::RowNotFound.into()))?;
        row.i64_at(0)
    })
    .unwrap()
}

fn fetch_text(db: &Database, sql: &'static str, args: Vec<SqlArg>) -> String {
    let datastore = db.datastore();
    db.run_sql_blocking_read(async move {
        let row = SqlRuntime::fetch_optional(datastore.read_exec(), sql, &args)
            .await?
            .ok_or_else(|| StateError::Database(sqlx::Error::RowNotFound.into()))?;
        row.text("value")
    })
    .unwrap()
}

fn execute(db: &Database, sql: &'static str, args: Vec<SqlArg>) {
    let datastore = db.datastore();
    db.run_sql_blocking_read(async move {
        SqlRuntime::execute(datastore.write_exec(), sql, &args).await?;
        Ok(())
    })
    .unwrap()
}

fn current_schema_version() -> i64 {
    crate::schema_migrations::embedded_catalog()
        .unwrap()
        .migrations
        .iter()
        .map(|migration| migration.version)
        .max()
        .unwrap()
}

fn postgres_sample_job(job_id: weaver_server_base::jobs::ids::JobId) -> ActiveJob {
    ActiveJob {
        job_id,
        nzb_hash: [0xA5; 32],
        nzb_path: PathBuf::from(format!("/tmp/postgres-{}.nzb", job_id.0)),
        nzb_zstd: crate::ingest::compress_nzb_bytes(
            br#"<?xml version="1.0"?><nzb xmlns="http://www.newzbin.com/DTD/2003/nzb"/>"#,
        )
        .unwrap(),
        output_dir: Location::local(PathBuf::from(format!("/tmp/postgres-{}", job_id.0))),
        created_at: 1_700_000_000 + job_id.0,
        category: Some("postgres".to_string()),
        metadata: vec![("engine".to_string(), "postgres".to_string())],
        status: crate::jobs::model::ActiveStatus::Queued,
        download_state: crate::jobs::model::DownloadState::Queued,
        post_state: crate::jobs::model::PostState::Idle,
        run_state: crate::jobs::model::RunState::Active,
        paused_resume_status: None,
        paused_resume_download_state: None,
        paused_resume_post_state: None,
        password_override: None,
        supplied_password_candidates: Vec::new(),
    }
}

fn postgres_sample_history(job_id: weaver_server_base::jobs::ids::JobId) -> JobHistoryRow {
    JobHistoryRow {
        output_share: None,
        failure: None,
        protocol: crate::jobs::Protocol::Nzb,
        job_id: job_id.0,
        job_hash: Some(vec![0xA5; 32]),
        name: format!("postgres-{}", job_id.0),
        status: HistoryStatus::Complete,
        failure_cause: None,
        error_message: None,
        total_bytes: 123,
        downloaded_bytes: 123,
        optional_recovery_bytes: 0,
        optional_recovery_downloaded_bytes: 0,
        failed_bytes: 0,
        health: 1000,
        category: Some("postgres".to_string()),
        output_dir: Some(format!("/tmp/postgres-{}", job_id.0)),
        nzb_path: Some(format!("/tmp/postgres-{}.nzb", job_id.0)),
        created_at: 1_700_000_000,
        completed_at: 1_700_000_100,
        metadata: [("engine".to_string(), "postgres".to_string())].into(),
        server_attribution: None,
        archived_at: None,
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
struct CanonicalSchema {
    tables: BTreeMap<String, CanonicalTable>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
struct CanonicalTable {
    columns: BTreeMap<String, CanonicalColumn>,
    primary_key: Vec<String>,
    foreign_keys: BTreeSet<CanonicalForeignKey>,
    unique_indexes: BTreeSet<CanonicalIndex>,
    indexes: BTreeSet<CanonicalIndex>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct CanonicalColumn {
    data_type: String,
    not_null: bool,
    default_value: Option<String>,
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
struct CanonicalForeignKey {
    columns: Vec<String>,
    foreign_table: String,
    foreign_columns: Vec<String>,
    on_delete: String,
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
struct CanonicalIndex {
    expressions: Vec<String>,
}

type ForeignKeyGroup = (String, String, Vec<(i64, String, String)>);

fn extract_canonical_schema(db: &Database) -> CanonicalSchema {
    let datastore = db.datastore();
    db.run_sql_blocking_read(async move {
        match datastore.engine() {
            SqlEngine::Sqlite => extract_sqlite_schema(&datastore).await,
            SqlEngine::Postgres => extract_postgres_schema(&datastore).await,
        }
    })
    .unwrap()
}

async fn extract_sqlite_schema(datastore: &StoreDatastore) -> Result<CanonicalSchema, StateError> {
    let rows = SqlRuntime::fetch_all(
        datastore.read_exec(),
        "SELECT name
           FROM sqlite_master
          WHERE type = 'table'
            AND name NOT LIKE 'sqlite_%'
            AND name NOT LIKE '_sqlx_%'
          ORDER BY name",
        &[],
    )
    .await?;
    let mut schema = CanonicalSchema::default();

    for row in rows {
        let table_name = row.text("name")?;
        let mut table = CanonicalTable::default();
        let column_rows = SqlRuntime::fetch_all(
            datastore.read_exec(),
            "SELECT name, type, pk, \"notnull\", dflt_value FROM pragma_table_info({})",
            &[SqlArg::Text(table_name.clone())],
        )
        .await?;
        let mut pk_columns = Vec::new();
        for column_row in column_rows {
            let column_name = column_row.text("name")?;
            let raw_type = column_row.text("type")?;
            let pk_position = column_row.i64("pk")?;
            let data_type = normalize_column_type(&raw_type);
            let default_value = normalize_default(
                &table_name,
                &column_name,
                &data_type,
                column_row.opt_text("dflt_value")?,
            );
            table.columns.insert(
                column_name.clone(),
                CanonicalColumn {
                    data_type,
                    not_null: column_row.i64("notnull")? != 0 || pk_position > 0,
                    default_value,
                },
            );
            if pk_position > 0 {
                pk_columns.push((pk_position, column_name));
            }
        }
        pk_columns.sort_by_key(|(position, _)| *position);
        table.primary_key = pk_columns
            .into_iter()
            .map(|(_, column_name)| column_name)
            .collect();

        table.foreign_keys = extract_sqlite_foreign_keys(datastore, &table_name).await?;
        let (unique_indexes, indexes) = extract_sqlite_indexes(datastore, &table_name).await?;
        table.unique_indexes = unique_indexes;
        table.indexes = indexes;
        schema.tables.insert(table_name, table);
    }

    Ok(schema)
}

async fn extract_sqlite_foreign_keys(
    datastore: &StoreDatastore,
    table_name: &str,
) -> Result<BTreeSet<CanonicalForeignKey>, StateError> {
    let rows = SqlRuntime::fetch_all(
        datastore.read_exec(),
        "SELECT id, seq, \"table\", \"from\", \"to\", on_delete
           FROM pragma_foreign_key_list({})",
        &[SqlArg::Text(table_name.to_string())],
    )
    .await?;
    let mut grouped: BTreeMap<i64, ForeignKeyGroup> = BTreeMap::new();

    for row in rows {
        let id = row.i64("id")?;
        let seq = row.i64("seq")?;
        let entry = grouped.entry(id).or_insert_with(|| {
            (
                row.text("table").unwrap_or_default(),
                normalize_referential_action(&row.text("on_delete").unwrap_or_default()),
                Vec::new(),
            )
        });
        entry
            .2
            .push((seq, row.text("from")?, row.text("to")?.to_ascii_lowercase()));
    }

    Ok(grouped
        .into_values()
        .map(|(foreign_table, on_delete, mut parts)| {
            parts.sort_by_key(|(seq, _, _)| *seq);
            CanonicalForeignKey {
                columns: parts
                    .iter()
                    .map(|(_, column, _)| column.to_ascii_lowercase())
                    .collect(),
                foreign_table: foreign_table.to_ascii_lowercase(),
                foreign_columns: parts
                    .into_iter()
                    .map(|(_, _, column)| column.to_ascii_lowercase())
                    .collect(),
                on_delete,
            }
        })
        .collect())
}

async fn extract_sqlite_indexes(
    datastore: &StoreDatastore,
    table_name: &str,
) -> Result<(BTreeSet<CanonicalIndex>, BTreeSet<CanonicalIndex>), StateError> {
    let rows = SqlRuntime::fetch_all(
        datastore.read_exec(),
        "SELECT name, \"unique\", origin FROM pragma_index_list({})",
        &[SqlArg::Text(table_name.to_string())],
    )
    .await?;
    let mut unique_indexes = BTreeSet::new();
    let mut indexes = BTreeSet::new();

    for row in rows {
        if row.opt_text("origin")?.as_deref() == Some("pk") {
            continue;
        }
        let index_name = row.text("name")?;
        let expressions =
            extract_sqlite_index_expressions(datastore, table_name, &index_name).await?;
        if expressions.is_empty() {
            continue;
        }
        let index = CanonicalIndex { expressions };
        if row.i64("unique")? != 0 {
            unique_indexes.insert(index);
        } else {
            indexes.insert(index);
        }
    }

    Ok((unique_indexes, indexes))
}

async fn extract_sqlite_index_expressions(
    datastore: &StoreDatastore,
    table_name: &str,
    index_name: &str,
) -> Result<Vec<String>, StateError> {
    let rows = SqlRuntime::fetch_all(
        datastore.read_exec(),
        "SELECT seqno, name, \"desc\", coll, key FROM pragma_index_xinfo({})",
        &[SqlArg::Text(index_name.to_string())],
    )
    .await?;
    // The index's own column list, read for its expression columns: SQLite
    // names no column for one.
    let mut listed: Option<Vec<String>> = None;
    let mut parts = Vec::new();
    for row in rows {
        if row.i64("key")? == 0 {
            continue;
        }
        let seqno = row.i64("seqno")?;
        // `index_xinfo` exposes the per-column sort direction in the `desc`
        // column (1 = DESC, 0 = ASC). Postgres renders the same direction in
        // `pg_indexes.indexdef` (e.g. `completed_at DESC`), so both sides must
        // encode it or descending indexes drift (see
        // normalize_index_direction).
        let descending = row.i64("desc")? != 0;
        let Some(column_name) = row.opt_text("name")? else {
            if listed.is_none() {
                listed = Some(sqlite_index_columns(datastore, index_name).await?);
            }
            let listed = listed.as_ref().unwrap();
            let expression = listed
                .get(usize::try_from(seqno).unwrap())
                .unwrap_or_else(|| panic!("{index_name} lists no column {seqno}: {listed:?}"));
            let (expression, _) = split_postgres_index_direction(expression);
            parts.push((
                seqno,
                normalize_index_direction(&canonical_index_expression(&expression), descending),
            ));
            continue;
        };
        let collation = row.opt_text("coll")?.unwrap_or_default();
        parts.push((
            seqno,
            normalize_index_direction(
                &normalize_sqlite_index_expression(table_name, &column_name, &collation),
                descending,
            ),
        ));
    }
    parts.sort_by_key(|(seqno, _)| *seqno);
    Ok(parts
        .into_iter()
        .map(|(_, expression)| expression)
        .collect())
}

// The column list of SQLite index `index_name` as its CREATE INDEX writes
// it, one entry a column, in order.
async fn sqlite_index_columns(
    datastore: &StoreDatastore,
    index_name: &str,
) -> Result<Vec<String>, StateError> {
    let row = SqlRuntime::fetch_optional(
        datastore.read_exec(),
        "SELECT sql FROM sqlite_master WHERE type = 'index' AND name = {}",
        &[SqlArg::Text(index_name.to_string())],
    )
    .await?
    .unwrap_or_else(|| panic!("{index_name} is not in sqlite_master"));
    let sql = row.text("sql")?;
    let on = sql
        .to_ascii_lowercase()
        .find(" on ")
        .unwrap_or_else(|| panic!("{index_name} names no table: {sql}"));
    let open = on + sql[on..].find('(').unwrap();
    let close = matching_closing_paren(&sql, open).unwrap();
    Ok(split_top_level_csv(&sql[open + 1..close]))
}

async fn extract_postgres_schema(
    datastore: &StoreDatastore,
) -> Result<CanonicalSchema, StateError> {
    let rows = SqlRuntime::fetch_all(
        datastore.read_exec(),
        "SELECT table_name,
                column_name,
                data_type,
                is_nullable,
                column_default
           FROM information_schema.columns
          WHERE table_schema = current_schema()
            AND table_name NOT LIKE '_sqlx_%'
          ORDER BY table_name, ordinal_position",
        &[],
    )
    .await?;
    let mut schema = CanonicalSchema::default();

    for row in rows {
        let table_name = row.text("table_name")?.to_ascii_lowercase();
        let column_name = row.text("column_name")?.to_ascii_lowercase();
        let raw_type = row.text("data_type")?;
        let data_type = normalize_column_type(&raw_type);
        let table = schema.tables.entry(table_name.clone()).or_default();
        table.columns.insert(
            column_name.clone(),
            CanonicalColumn {
                data_type: data_type.clone(),
                not_null: row.text("is_nullable")? == "NO",
                default_value: normalize_default(
                    &table_name,
                    &column_name,
                    &data_type,
                    row.opt_text("column_default")?,
                ),
            },
        );
    }

    apply_postgres_primary_keys(datastore, &mut schema).await?;
    apply_postgres_foreign_keys(datastore, &mut schema).await?;
    apply_postgres_indexes(datastore, &mut schema).await?;
    Ok(schema)
}

async fn apply_postgres_primary_keys(
    datastore: &StoreDatastore,
    schema: &mut CanonicalSchema,
) -> Result<(), StateError> {
    let rows = SqlRuntime::fetch_all(
        datastore.read_exec(),
        "SELECT tc.table_name,
                kcu.column_name,
                kcu.ordinal_position::BIGINT AS ordinal_position
           FROM information_schema.table_constraints tc
           JOIN information_schema.key_column_usage kcu
             ON tc.constraint_catalog = kcu.constraint_catalog
            AND tc.constraint_schema = kcu.constraint_schema
            AND tc.constraint_name = kcu.constraint_name
          WHERE tc.table_schema = current_schema()
            AND tc.constraint_type = 'PRIMARY KEY'
            AND tc.table_name NOT LIKE '_sqlx_%'
          ORDER BY tc.table_name, kcu.ordinal_position",
        &[],
    )
    .await?;
    let mut grouped: BTreeMap<String, Vec<(i64, String)>> = BTreeMap::new();
    for row in rows {
        grouped
            .entry(row.text("table_name")?.to_ascii_lowercase())
            .or_default()
            .push((
                row.i64("ordinal_position")?,
                row.text("column_name")?.to_ascii_lowercase(),
            ));
    }

    for (table_name, mut columns) in grouped {
        if let Some(table) = schema.tables.get_mut(&table_name) {
            columns.sort_by_key(|(position, _)| *position);
            table.primary_key = columns
                .into_iter()
                .map(|(_, column_name)| column_name)
                .collect();
            for column_name in &table.primary_key {
                if let Some(column) = table.columns.get_mut(column_name) {
                    column.not_null = true;
                }
            }
        }
    }
    Ok(())
}

async fn apply_postgres_foreign_keys(
    datastore: &StoreDatastore,
    schema: &mut CanonicalSchema,
) -> Result<(), StateError> {
    let rows = SqlRuntime::fetch_all(
        datastore.read_exec(),
        "SELECT con.conname AS constraint_name,
                rel.relname AS table_name,
                src.attname AS column_name,
                ord.ordinality::BIGINT AS ordinal_position,
                foreign_rel.relname AS foreign_table_name,
                dst.attname AS foreign_column_name,
                con.confdeltype::TEXT AS delete_action
           FROM pg_constraint con
           JOIN pg_class rel ON rel.oid = con.conrelid
           JOIN pg_namespace nsp ON nsp.oid = rel.relnamespace
           JOIN pg_class foreign_rel ON foreign_rel.oid = con.confrelid
           JOIN unnest(con.conkey, con.confkey) WITH ORDINALITY AS ord(attnum, refattnum, ordinality)
             ON TRUE
           JOIN pg_attribute src ON src.attrelid = con.conrelid AND src.attnum = ord.attnum
           JOIN pg_attribute dst ON dst.attrelid = con.confrelid AND dst.attnum = ord.refattnum
          WHERE nsp.nspname = current_schema()
            AND con.contype = 'f'
            AND rel.relname NOT LIKE '_sqlx_%'
          ORDER BY rel.relname, con.conname, ord.ordinality",
        &[],
    )
    .await?;
    let mut grouped: BTreeMap<(String, String), ForeignKeyGroup> = BTreeMap::new();

    for row in rows {
        let table_name = row.text("table_name")?.to_ascii_lowercase();
        let constraint_name = row.text("constraint_name")?;
        let entry = grouped
            .entry((table_name, constraint_name))
            .or_insert_with(|| {
                (
                    row.text("foreign_table_name")
                        .unwrap_or_default()
                        .to_ascii_lowercase(),
                    normalize_postgres_referential_action(
                        &row.text("delete_action").unwrap_or_default(),
                    ),
                    Vec::new(),
                )
            });
        entry.2.push((
            row.i64("ordinal_position")?,
            row.text("column_name")?.to_ascii_lowercase(),
            row.text("foreign_column_name")?.to_ascii_lowercase(),
        ));
    }

    for ((table_name, _), (foreign_table, on_delete, mut parts)) in grouped {
        if let Some(table) = schema.tables.get_mut(&table_name) {
            parts.sort_by_key(|(position, _, _)| *position);
            table.foreign_keys.insert(CanonicalForeignKey {
                columns: parts
                    .iter()
                    .map(|(_, column, _)| column.to_string())
                    .collect(),
                foreign_table,
                foreign_columns: parts.into_iter().map(|(_, _, column)| column).collect(),
                on_delete,
            });
        }
    }

    Ok(())
}

async fn apply_postgres_indexes(
    datastore: &StoreDatastore,
    schema: &mut CanonicalSchema,
) -> Result<(), StateError> {
    let rows = SqlRuntime::fetch_all(
        datastore.read_exec(),
        "SELECT tablename AS table_name,
                indexname,
                indexdef
           FROM pg_indexes
          WHERE schemaname = current_schema()
            AND tablename NOT LIKE '_sqlx_%'
          ORDER BY tablename, indexname",
        &[],
    )
    .await?;

    for row in rows {
        let table_name = row.text("table_name")?.to_ascii_lowercase();
        let index_name = row.text("indexname")?.to_ascii_lowercase();
        let indexdef = row.text("indexdef")?;
        let normalized = indexdef.to_ascii_lowercase();
        if index_name.ends_with("_pkey") {
            continue;
        }
        // The History search's trigram index: pg_trgm is Postgres's, and
        // SQLite's search is LIKE over the same column alone (migration 88).
        if (table_name.as_str(), index_name.as_str())
            == ("job_history", "idx_job_history_search_key_trgm")
        {
            continue;
        }
        let expressions = postgres_index_expressions(&indexdef);
        if expressions.is_empty() {
            continue;
        }
        let index = CanonicalIndex { expressions };
        if let Some(table) = schema.tables.get_mut(&table_name) {
            if normalized.starts_with("create unique index") {
                if index.expressions == table.primary_key {
                    continue;
                }
                table.unique_indexes.insert(index);
            } else {
                table.indexes.insert(index);
            }
        }
    }

    Ok(())
}

fn normalize_column_type(raw_type: &str) -> String {
    let raw = raw_type.trim().to_ascii_lowercase();
    if raw.contains("int") {
        "integer".to_string()
    } else if raw == "blob" || raw == "bytea" {
        "bytes".to_string()
    } else if raw == "real" || raw == "double precision" {
        "float".to_string()
    } else if raw == "bool" || raw == "boolean" {
        "bool".to_string()
    } else {
        raw
    }
}

fn normalize_default(
    _table: &str,
    _column: &str,
    data_type: &str,
    default_value: Option<String>,
) -> Option<String> {
    let mut value = default_value?.trim().to_string();
    if value.is_empty() || value.eq_ignore_ascii_case("null") {
        return None;
    }
    if value.to_ascii_lowercase().starts_with("nextval(") {
        return None;
    }
    value = strip_outer_parentheses(&value);
    value = strip_unquoted_pg_cast(&value);

    if data_type == "bool" {
        return match value.trim().to_ascii_lowercase().as_str() {
            "1" | "true" => Some("true".to_string()),
            "0" | "false" => Some("false".to_string()),
            _ => Some(value.trim().to_ascii_lowercase()),
        };
    }

    let value = value.trim();
    if value.starts_with('\'') && value.ends_with('\'') && value.len() >= 2 {
        let unquoted = value[1..value.len() - 1].replace("''", "'");
        if data_type == "integer" && unquoted.parse::<i64>().is_ok() {
            Some(unquoted)
        } else if data_type == "float" && unquoted.parse::<f64>().is_ok() {
            Some(unquoted.to_ascii_lowercase())
        } else {
            Some(format!("text:{unquoted}"))
        }
    } else {
        Some(value.to_ascii_lowercase())
    }
}

// SQLite has no boolean type: a column Postgres declares BOOLEAN is an
// INTEGER of 0 or 1 there. Each SQLite INTEGER column that Postgres holds as
// a boolean is read as one, its 0 or 1 default as false or true.
fn align_sqlite_booleans(sqlite: &mut CanonicalSchema, postgres: &CanonicalSchema) {
    for (table_name, table) in &mut sqlite.tables {
        let Some(postgres_table) = postgres.tables.get(table_name) else {
            continue;
        };
        for (column_name, column) in &mut table.columns {
            let postgres_bool = postgres_table
                .columns
                .get(column_name)
                .is_some_and(|column| column.data_type == "bool");
            if !postgres_bool || column.data_type != "integer" {
                continue;
            }
            column.data_type = "bool".to_string();
            column.default_value = column
                .default_value
                .take()
                .map(|value| match value.as_str() {
                    "0" => "false".to_string(),
                    "1" => "true".to_string(),
                    _ => value,
                });
        }
    }
}

fn normalize_referential_action(action: &str) -> String {
    action.trim().replace(' ', "_").to_ascii_lowercase()
}

fn normalize_postgres_referential_action(action: &str) -> String {
    match action {
        "a" => "no_action".to_string(),
        "r" => "restrict".to_string(),
        "c" => "cascade".to_string(),
        "n" => "set_null".to_string(),
        "d" => "set_default".to_string(),
        other => normalize_referential_action(other),
    }
}

fn normalize_sqlite_index_expression(_table: &str, column: &str, collation: &str) -> String {
    let column = column.trim_matches('"').to_ascii_lowercase();
    if collation.eq_ignore_ascii_case("NOCASE") {
        format!("lower({column})")
    } else {
        column
    }
}

// Append a canonical descending marker so both dialects encode index sort
// direction identically. Postgres only prints the non-default `DESC` in
// `pg_indexes.indexdef` (ascending is implicit), so ascending columns carry no
// suffix on either side and descending columns become `"<expr> desc"`.
fn normalize_index_direction(expression: &str, descending: bool) -> String {
    if descending {
        format!("{} desc", expression.trim())
    } else {
        expression.trim().to_string()
    }
}

// Split a trailing Postgres sort-direction clause off an index-column
// expression, returning the bare expression plus whether it is descending. A
// default `NULLS FIRST/LAST` clause (which Postgres omits from `indexdef`) is
// dropped as well so it does not create spurious drift against SQLite, which
// never surfaces one.
fn split_postgres_index_direction(expression: &str) -> (String, bool) {
    let mut rest = expression.trim();
    if let Some(stripped) = strip_trailing_keyword(rest, "nulls first")
        .or_else(|| strip_trailing_keyword(rest, "nulls last"))
    {
        rest = stripped.trim_end();
    }
    if let Some(stripped) = strip_trailing_keyword(rest, "desc") {
        return (stripped.trim_end().to_string(), true);
    }
    if let Some(stripped) = strip_trailing_keyword(rest, "asc") {
        return (stripped.trim_end().to_string(), false);
    }
    (rest.to_string(), false)
}

// Strip a whitespace-delimited trailing keyword (case-insensitive), returning
// the prefix when the keyword is present and preceded by whitespace (so column
// names ending in the keyword's letters, like `foodesc`, are not matched).
fn strip_trailing_keyword<'a>(value: &'a str, keyword: &str) -> Option<&'a str> {
    let trimmed = value.trim_end();
    let prefix = trimmed.get(..trimmed.len().checked_sub(keyword.len())?)?;
    let tail = &trimmed[prefix.len()..];
    if tail.eq_ignore_ascii_case(keyword) && prefix.ends_with(char::is_whitespace) {
        Some(prefix)
    } else {
        None
    }
}

// An index's key columns from its `indexdef`, then any INCLUDE columns: a
// covering index SQLite writes with the covered column as its last key.
fn postgres_index_expressions(indexdef: &str) -> Vec<String> {
    let Some(using_pos) = indexdef.to_ascii_lowercase().find(" using ") else {
        return Vec::new();
    };
    let after_using = &indexdef[using_pos..];
    let Some(open_rel) = after_using.find('(') else {
        return Vec::new();
    };
    let open = using_pos + open_rel;
    let Some(close) = matching_closing_paren(indexdef, open) else {
        return Vec::new();
    };
    let mut expressions: Vec<String> = split_top_level_csv(&indexdef[open + 1..close])
        .into_iter()
        .map(|expression| normalize_postgres_index_expression(&expression))
        .collect();
    let rest = &indexdef[close + 1..];
    if rest
        .to_ascii_lowercase()
        .trim_start()
        .starts_with("include (")
    {
        let open = close + 1 + rest.find('(').unwrap();
        let close = matching_closing_paren(indexdef, open).unwrap();
        expressions.extend(
            split_top_level_csv(&indexdef[open + 1..close])
                .iter()
                .map(|column| canonical_index_expression(column)),
        );
    }
    expressions
}

fn normalize_postgres_index_expression(expression: &str) -> String {
    // Peel off any trailing ASC/DESC (+ NULLS clause) before normalizing the
    // bare column/expression, then re-encode the direction with the shared
    // marker so it matches the SQLite side.
    let (expression, descending) = split_postgres_index_direction(expression);
    normalize_index_direction(&canonical_index_expression(&expression), descending)
}

// An index column's expression in one spelling for both engines: casts,
// quotes and spacing dropped, lower case, `COLLATE "C"` dropped (byte order,
// SQLite's default), and Postgres's ASCII fold `translate(x, 'A..Z',
// 'a..z')` read as SQLite's `lower(x)`, which folds the same letters.
fn canonical_index_expression(expression: &str) -> String {
    let text = strip_pg_casts(expression)
        .replace('"', "")
        .to_ascii_lowercase();
    let mut spaced = String::with_capacity(text.len());
    for word in text.split_whitespace() {
        if !spaced.is_empty() {
            spaced.push(' ');
        }
        spaced.push_str(word);
    }
    let text = spaced
        .replace("( ", "(")
        .replace(" )", ")")
        .replace(" ,", ",");
    let text = remove_collation(&text, " collate c");
    let text = remove_collation(&text, " collate binary");
    let text = fold_translate_to_lower(&text);
    strip_outer_parentheses(&text)
}

// `text` without each `collation` clause that ends at a word boundary.
fn remove_collation(text: &str, collation: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(at) = rest.find(collation) {
        let after = &rest[at + collation.len()..];
        let bounded = after
            .chars()
            .next()
            .is_none_or(|c| !(c.is_ascii_alphanumeric() || c == '_'));
        out.push_str(&rest[..at]);
        if !bounded {
            out.push_str(collation);
        }
        rest = after;
    }
    out.push_str(rest);
    out
}

// Every `translate(x, 'abc..z', 'abc..z')` in lower-cased `text` as
// `lower(x)`.
fn fold_translate_to_lower(text: &str) -> String {
    const ALPHABET: &str = "'abcdefghijklmnopqrstuvwxyz'";
    let mut text = text.to_string();
    let mut from = 0;
    while let Some(found) = text[from..].find("translate(") {
        let at = from + found;
        let open = at + "translate".len();
        let Some(close) = matching_closing_paren(&text, open) else {
            break;
        };
        let args = split_top_level_csv(&text[open + 1..close]);
        if args.len() == 3 && args[1] == ALPHABET && args[2] == ALPHABET {
            text = format!("{}lower({}){}", &text[..at], args[0], &text[close + 1..]);
        }
        from = at + 1;
    }
    text
}

// `value` without its Postgres casts (`::text`, `::bigint[]`), outside
// string literals.
fn strip_pg_casts(value: &str) -> String {
    let chars: Vec<char> = value.chars().collect();
    let mut out = String::with_capacity(value.len());
    let mut in_quote = false;
    let mut i = 0usize;
    while i < chars.len() {
        if chars[i] == '\'' {
            in_quote = !in_quote;
        } else if !in_quote && chars[i] == ':' && chars.get(i + 1) == Some(&':') {
            i += 2;
            while i < chars.len()
                && (chars[i].is_ascii_alphanumeric() || matches!(chars[i], '_' | '[' | ']'))
            {
                i += 1;
            }
            continue;
        }
        out.push(chars[i]);
        i += 1;
    }
    out
}

fn advance_sql_quote(bytes: &[u8], i: usize, in_quote: &mut bool) -> usize {
    if *in_quote && i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
        i + 1
    } else {
        *in_quote = !*in_quote;
        i
    }
}

fn split_top_level_csv(input: &str) -> Vec<String> {
    let mut parts = Vec::new();
    let mut start = 0usize;
    let mut depth = 0i32;
    let mut in_quote = false;
    let bytes = input.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        match bytes[i] {
            b'\'' => i = advance_sql_quote(bytes, i, &mut in_quote),
            b'(' if !in_quote => depth += 1,
            b')' if !in_quote => depth -= 1,
            b',' if !in_quote && depth == 0 => {
                parts.push(input[start..i].trim().to_string());
                start = i + 1;
            }
            _ => {}
        }
        i += 1;
    }
    let tail = input[start..].trim();
    if !tail.is_empty() {
        parts.push(tail.to_string());
    }
    parts
}

fn strip_outer_parentheses(value: &str) -> String {
    let mut current = value.trim().to_string();
    loop {
        let trimmed = current.trim();
        if trimmed.starts_with('(')
            && trimmed.ends_with(')')
            && matching_closing_paren(trimmed, 0) == Some(trimmed.len() - 1)
        {
            current = trimmed[1..trimmed.len() - 1].trim().to_string();
        } else {
            return trimmed.to_string();
        }
    }
}

fn matching_closing_paren(value: &str, open: usize) -> Option<usize> {
    let mut depth = 0i32;
    let mut in_quote = false;
    let bytes = value.as_bytes();
    let mut i = open;
    while i < bytes.len() {
        match bytes[i] {
            b'\'' => i = advance_sql_quote(bytes, i, &mut in_quote),
            b'(' if !in_quote => depth += 1,
            b')' if !in_quote => {
                depth -= 1;
                if depth == 0 {
                    return Some(i);
                }
            }
            _ => {}
        }
        i += 1;
    }
    None
}

fn strip_unquoted_pg_cast(value: &str) -> String {
    let bytes = value.as_bytes();
    let mut in_quote = false;
    let mut i = 0usize;
    while i + 1 < bytes.len() {
        match bytes[i] {
            b'\'' => i = advance_sql_quote(bytes, i, &mut in_quote),
            b':' if !in_quote && bytes[i + 1] == b':' => return value[..i].trim().to_string(),
            _ => {}
        }
        i += 1;
    }
    value.trim().to_string()
}

#[test]
fn normalizes_quoted_numeric_defaults_as_numeric() {
    assert_eq!(
        normalize_default(
            "active_extracted",
            "output_size",
            "integer",
            Some("-1".into())
        ),
        Some("-1".to_string())
    );
    assert_eq!(
        normalize_default(
            "active_extracted",
            "output_size",
            "integer",
            Some("'-1'::bigint".into())
        ),
        Some("-1".to_string())
    );
}

#[test]
fn descending_index_direction_canonicalizes_across_dialects() {
    // A descending column produced by SQLite (`index_xinfo.desc = 1`) and the
    // matching Postgres `indexdef` fragment must canonicalize to the same token,
    // while ascending columns carry no direction suffix on either side.
    let sqlite_desc = normalize_index_direction(
        &normalize_sqlite_index_expression("job_history", "completed_at", "BINARY"),
        true,
    );
    let postgres_desc = normalize_postgres_index_expression("completed_at DESC");
    assert_eq!(sqlite_desc, "completed_at desc");
    assert_eq!(sqlite_desc, postgres_desc);

    let sqlite_asc = normalize_index_direction(
        &normalize_sqlite_index_expression("job_history", "completed_at", "BINARY"),
        false,
    );
    let postgres_asc = normalize_postgres_index_expression("completed_at");
    assert_eq!(sqlite_asc, "completed_at");
    assert_eq!(sqlite_asc, postgres_asc);

    // A default NULLS clause on a descending Postgres column is dropped, and the
    // NOCASE→lower() equivalence composes with the descending marker.
    assert_eq!(
        normalize_postgres_index_expression("completed_at DESC NULLS FIRST"),
        "completed_at desc"
    );
    assert_eq!(
        normalize_postgres_index_expression("lower(name) DESC"),
        normalize_index_direction(
            &normalize_sqlite_index_expression("categories", "name", "NOCASE"),
            true,
        )
    );

    // A column whose name merely ends in the letters of a direction keyword is
    // not mistaken for one.
    assert_eq!(
        normalize_postgres_index_expression("codesc"),
        "codesc",
        "column name ending in 'desc' must not be parsed as a direction"
    );
}

fn assert_json_arg_binds_as_text(db: &Database) {
    execute(
        db,
        "CREATE TABLE json_text_probe (id INTEGER PRIMARY KEY, value TEXT NOT NULL)",
        vec![],
    );
    let value = weaver_json::json!({
        "kind": "probe",
        "nested": [true, null, 7],
    });
    let expected = value.to_string();
    execute(
        db,
        "INSERT INTO json_text_probe (id, value) VALUES ({}, {})",
        vec![SqlArg::I32(1), SqlArg::Json(value)],
    );
    assert_eq!(
        fetch_text(
            db,
            "SELECT value FROM json_text_probe WHERE id = {}",
            vec![SqlArg::I32(1)],
        ),
        expected
    );
}

#[test]
fn open_in_memory_creates_schema() {
    let db = Database::open_in_memory().unwrap();
    assert!(db.is_empty().unwrap());
}

#[test]
fn sqlite_json_arg_binds_as_text() {
    let db = Database::open_in_memory().unwrap();
    assert_json_arg_binds_as_text(&db);
}

#[test]
fn open_in_memory_stamps_sqlx_migration_ledger() {
    let db = Database::open_in_memory().unwrap();
    let latest_version = fetch_i64(
        &db,
        "SELECT MAX(version) AS value FROM _sqlx_migrations",
        vec![],
    );
    assert_eq!(latest_version, current_schema_version());
}

#[test]
fn schema_version_is_set() {
    let db = Database::open_in_memory().unwrap();
    let version = fetch_i64(&db, "SELECT version FROM schema_version", vec![]);
    assert_eq!(version, current_schema_version());
}

#[test]
fn open_applies_sqlite_file_pragmas() {
    let temp = tempfile::tempdir().unwrap();
    let db = Database::open(&temp.path().join("weaver.db")).unwrap();

    let cache_size = fetch_i64(&db, "PRAGMA cache_size", vec![]);
    assert_eq!(cache_size, -2048);

    let mmap_size = fetch_i64(&db, "PRAGMA mmap_size", vec![]);
    assert_eq!(mmap_size, 16 * 1024 * 1024);

    let wal_autocheckpoint = fetch_i64(&db, "PRAGMA wal_autocheckpoint", vec![]);
    assert_eq!(wal_autocheckpoint, 0);

    let journal_size_limit = fetch_i64(&db, "PRAGMA journal_size_limit", vec![]);
    assert_eq!(journal_size_limit, 64 * 1024 * 1024);
}

// Closing the database ends the WAL checkpoint task, its connection closed,
// while another owner still holds the services, as the background writer
// does: the file is free to be replaced as soon as the close returns.
#[test]
fn close_ends_the_wal_checkpoint_task_while_another_owner_holds_the_services() {
    let temp = tempfile::tempdir().unwrap();
    let db = Database::open(&temp.path().join("weaver.db")).unwrap();
    let held = db.services().clone();
    assert_eq!(held.checkpointer_ended(), Some(false));

    db.close().unwrap();

    assert_eq!(held.checkpointer_ended(), Some(true));
    // A later stop, as the last handle drops, has nothing left to do.
    drop(held);
}

#[test]
fn open_file_database_stamps_sqlx_migration_ledger() {
    let temp = tempfile::tempdir().unwrap();
    let db = Database::open(&temp.path().join("weaver.db")).unwrap();
    let catalog = crate::schema_migrations::embedded_catalog().unwrap();

    let latest_version = fetch_i64(
        &db,
        "SELECT MAX(version) AS value FROM _sqlx_migrations",
        vec![],
    );
    assert_eq!(latest_version, current_schema_version());

    let migration_count = fetch_i64(
        &db,
        "SELECT COUNT(*) AS value FROM _sqlx_migrations",
        vec![],
    );
    assert_eq!(migration_count, catalog.migrations.len() as i64);

    let checksum_algo = fetch_text(
        &db,
        "SELECT checksum_algo AS value FROM _sqlx_migrations WHERE version = {}",
        vec![SqlArg::I64(current_schema_version())],
    );
    assert_eq!(checksum_algo, "blake3");
}

#[test]
fn reserve_next_job_id_remains_monotonic_across_reopen_without_history_rows() {
    let temp = tempfile::tempdir().unwrap();
    let db_path = temp.path().join("weaver.db");

    {
        let db = Database::open(&db_path).unwrap();
        assert_eq!(db.reserve_next_job_id().unwrap().0, 10_000);

        execute(&db, "DELETE FROM active_jobs", vec![]);
        execute(&db, "DELETE FROM job_history", vec![]);
    }

    let db = Database::open(&db_path).unwrap();
    assert_eq!(db.reserve_next_job_id().unwrap().0, 10_001);

    let persisted_next = fetch_text(
        &db,
        "SELECT value FROM settings WHERE key = 'next_job_id'",
        vec![],
    );
    assert_eq!(persisted_next, "10002");
}

#[tokio::test]
async fn flush_write_queue_succeeds_without_raw_sqlite_connection() {
    let db = Database::open_in_memory().unwrap();
    db.flush_write_queue().await.unwrap();
}

mod checkpoint;

#[test]
fn writer_task_does_not_retain_database_sender() {
    let db = Database::open_in_memory().unwrap();
    assert_eq!(db.writer_tx.strong_count(), 1);
}

#[tokio::test]
async fn writer_queue_write_and_events_execute_in_enqueue_order() {
    // The single serialized writer consumer awaits each command before the next,
    // so generic `Write` ops and `InsertJobEvents` must persist their rows in
    // enqueue order. Each command inserts one job_event for the same job; because
    // get_job_events returns rows in insertion order, the resulting sequence must
    // match the order the commands were enqueued.
    let db = Database::open_in_memory().unwrap();
    let job_id = 4242_u64;

    // Enqueue: Write(0), InsertJobEvents(1), Write(2), InsertJobEvents(3), Write(4).
    for i in 0..5u64 {
        let kind = StoredEventKind::of_stored(format!("K{i}"));
        if i.is_multiple_of(2) {
            db.try_queue_write(WriteLabel::Test, move |db| {
                db.insert_job_event(job_id, i as i64, kind, "w", None)
            })
            .unwrap();
        } else {
            db.queue_job_events(vec![JobEvent {
                job_id,
                timestamp: i as i64,
                kind,
                message: "e".to_string(),
                file_id: None,
            }])
            .await
            .unwrap();
        }
    }

    db.flush_write_queue().await.unwrap();

    let kinds: Vec<String> = db
        .get_job_events(job_id)
        .unwrap()
        .into_iter()
        .map(|event| event.kind.as_str().to_string())
        .collect();
    assert_eq!(
        kinds,
        vec![
            "K0".to_string(),
            "K1".to_string(),
            "K2".to_string(),
            "K3".to_string(),
            "K4".to_string(),
        ],
        "ordered writer queue did not preserve enqueue order across Write/InsertJobEvents"
    );
}

#[tokio::test]
async fn flush_write_queue_completes_after_queued_generic_write_runs() {
    // flush_write_queue enqueues a Flush behind existing commands and waits for
    // its reply, so a generic Write enqueued before the flush must have executed
    // by the time the flush returns.
    let db = Database::open_in_memory().unwrap();
    let ran = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let ran_op = ran.clone();
    db.try_queue_write(WriteLabel::Test, move |_db| {
        ran_op.store(true, std::sync::atomic::Ordering::SeqCst);
        Ok(())
    })
    .unwrap();

    db.flush_write_queue().await.unwrap();
    assert!(
        ran.load(std::sync::atomic::Ordering::SeqCst),
        "flush_write_queue returned before the queued generic write ran"
    );
}

#[tokio::test]
async fn try_queue_write_full_queue_resend_is_covered_by_flush() {
    // Fill the bounded writer queue so subsequent try_queue_write calls take the
    // Full re-send path (a background re-send tracked by pending_write_retries).
    // flush_write_queue must wait for those re-sends via
    // wait_for_pending_write_retries, so every write lands before it returns.
    let db = Database::open_in_memory().unwrap();
    let job_id = 7777_u64;

    // A gate the first queued op blocks on, stalling the consumer so the queue
    // backs up and try_send starts returning Full.
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    let release_rx = std::sync::Mutex::new(release_rx);
    db.try_queue_write(WriteLabel::Test, move |_db| {
        let _ = release_rx.lock().unwrap().recv();
        Ok(())
    })
    .unwrap();

    // Enqueue many more writes than the queue capacity (128) so a large share go
    // through the Full re-send path while the consumer is gated.
    let total = 400usize;
    for i in 0..total {
        let kind = StoredEventKind::of_stored(format!("R{i:04}"));
        db.try_queue_write(WriteLabel::Test, move |db| {
            db.insert_job_event(job_id, i as i64, kind, "r", None)
        })
        .unwrap();
    }

    // At least some re-sends should be pending while the consumer is gated.
    // (Not asserted as a hard count to avoid timing flakiness — the flush
    // contract below is what matters.)

    // Release the gate and flush; flush must wait for pending re-sends.
    release_tx.send(()).unwrap();
    db.flush_write_queue().await.unwrap();

    assert_eq!(
        db.get_job_events(job_id).unwrap().len(),
        total,
        "flush_write_queue did not cover writes queued through the Full re-send path"
    );
}

// A write queued while earlier writes wait for room in the full queue runs
// after them, even though the queue has room again by the time it is queued.
// That holds for a job's archive and its events too. The writer runs on the
// runtime's workers, so the test may block on it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_write_never_overtakes_the_writes_waiting_for_room_in_a_full_queue() {
    let db = Database::open_in_memory().unwrap();
    let order = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let job_id = weaver_server_base::jobs::ids::JobId(7171);
    // What the last waiting write saw of the job's archive and events.
    let seen_by_last = std::sync::Arc::new(std::sync::Mutex::new(None));

    // The first op holds the writer until it is released, so the queue
    // fills and the rest wait for room.
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    let release_rx = std::sync::Mutex::new(release_rx);
    db.try_queue_write(WriteLabel::Test, move |_db| {
        let _ = release_rx.lock().unwrap().recv();
        Ok(())
    })
    .unwrap();
    let (first_ran_tx, first_ran_rx) = std::sync::mpsc::channel::<()>();
    let total = 400usize;
    for i in 0..total {
        let order = order.clone();
        let first_ran = (i == 0).then(|| first_ran_tx.clone());
        let seen = (i + 1 == total).then(|| seen_by_last.clone());
        db.try_queue_write(WriteLabel::Test, move |db| {
            order.lock().unwrap().push(i);
            if let Some(seen) = seen {
                *seen.lock().unwrap() = Some((
                    db.get_job_history(job_id.0).unwrap().is_some(),
                    db.get_job_events(job_id.0).unwrap().len(),
                ));
            }
            if let Some(first_ran) = first_ran {
                let _ = first_ran.send(());
            }
            Ok(())
        })
        .unwrap();
    }

    // The writer takes the first waiting write off the queue, so the queue
    // has room while the writes past its end still wait for it.
    release_tx.send(()).unwrap();
    first_ran_rx.recv().unwrap();
    let late = order.clone();
    db.try_queue_write(WriteLabel::Test, move |_db| {
        late.lock().unwrap().push(total);
        Ok(())
    })
    .unwrap();
    db.queue_archive_job(job_id, postgres_sample_history(job_id))
        .await
        .unwrap();
    db.queue_job_events(vec![JobEvent {
        job_id: job_id.0,
        timestamp: 1,
        kind: StoredEventKind::of_stored("late"),
        message: "queued behind the waiting writes".to_string(),
        file_id: None,
    }])
    .await
    .unwrap();

    db.flush_write_queue().await.unwrap();
    assert_eq!(
        *order.lock().unwrap(),
        (0..=total).collect::<Vec<_>>(),
        "every write ran in the order it was queued"
    );
    assert_eq!(
        *seen_by_last.lock().unwrap(),
        Some((false, 0)),
        "the archive and the events queued behind the waiting writes ran after them"
    );
    assert!(db.get_job_history(job_id.0).unwrap().is_some());
    assert_eq!(db.get_job_events(job_id.0).unwrap().len(), 1);
}

// Drives the Postgres lane writer directly. The ops below never touch the
// database, so an in-memory SQLite handle stands in for the one they receive;
// what is under test is only when each op is allowed to run.
fn spawn_lane_writer(
    db: &Database,
    concurrency: usize,
) -> (mpsc::Sender<QueuedWrite>, tokio::task::JoinHandle<()>) {
    spawn_capped_lane_writer(db, concurrency, 64, 64)
}

fn spawn_capped_lane_writer(
    db: &Database,
    concurrency: usize,
    max_taken: usize,
    queue_capacity: usize,
) -> (mpsc::Sender<QueuedWrite>, tokio::task::JoinHandle<()>) {
    let (tx, rx) = mpsc::channel(queue_capacity);
    let worker = tokio::spawn(run_postgres_write_lanes(
        rx,
        DatabaseWriterExecutor::from_database(db),
        db.writer_task_handle(),
        concurrency,
        max_taken,
    ));
    (tx, worker)
}

fn lane_write(
    lane: Option<WriteLane>,
    op: impl FnOnce(&Database) -> Result<(), StateError> + Send + 'static,
) -> QueuedWrite {
    QueuedWrite {
        queued_at: Instant::now(),
        command: DbWriteCommand::Write {
            label: crate::persistence::WriteLabel::Test,
            lane,
            op: Box::new(op),
            committed: None,
        },
    }
}

async fn send_lane_write(
    tx: &mpsc::Sender<QueuedWrite>,
    job_id: Option<u64>,
    op: impl FnOnce(&Database) -> Result<(), StateError> + Send + 'static,
) {
    tx.send(lane_write(job_id.map(WriteLane::Job), op))
        .await
        .unwrap();
}

async fn flush_lane_writer(tx: &mpsc::Sender<QueuedWrite>) {
    let (reply, done) = oneshot::channel();
    tx.send(QueuedWrite {
        queued_at: Instant::now(),
        command: DbWriteCommand::Flush { reply },
    })
    .await
    .unwrap();
    done.await.unwrap();
}

type LaneLog = std::sync::Arc<std::sync::Mutex<Vec<&'static str>>>;

fn push_lane_log(log: &LaneLog, entry: &'static str) {
    log.lock().unwrap().push(entry);
}

// An op that blocks until `release` fires, then logs `entry`.
fn gated_lane_op(
    log: &LaneLog,
    entry: &'static str,
    release: std::sync::mpsc::Receiver<()>,
) -> impl FnOnce(&Database) -> Result<(), StateError> + Send + 'static {
    let log = log.clone();
    move |_db| {
        release.recv().unwrap();
        push_lane_log(&log, entry);
        Ok(())
    }
}

#[tokio::test]
async fn postgres_lanes_run_different_jobs_writes_at_the_same_time() {
    // Each op waits at a two-party barrier, so neither can finish unless both
    // are running at once. A serial writer never reaches the flush.
    let db = Database::open_in_memory().unwrap();
    let (tx, worker) = spawn_lane_writer(&db, 2);
    let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));
    for job_id in [1_u64, 2] {
        let barrier = barrier.clone();
        send_lane_write(&tx, Some(job_id), move |_db| {
            barrier.wait();
            Ok(())
        })
        .await;
    }
    flush_lane_writer(&tx).await;
    drop(tx);
    worker.await.unwrap();
}

#[tokio::test]
async fn postgres_lanes_keep_one_jobs_writes_in_submission_order() {
    // Job 1's first write is held until job 2's write runs and releases it. Job
    // 2 overtaking job 1 is the point of the lanes; job 1's second write
    // overtaking its first is what they must never allow.
    let db = Database::open_in_memory().unwrap();
    let (tx, worker) = spawn_lane_writer(&db, 4);
    let log = LaneLog::default();
    let (release_tx, release_rx) = std::sync::mpsc::channel();

    send_lane_write(&tx, Some(1), gated_lane_op(&log, "job1-first", release_rx)).await;
    let second_log = log.clone();
    send_lane_write(&tx, Some(1), move |_db| {
        push_lane_log(&second_log, "job1-second");
        Ok(())
    })
    .await;
    let other_log = log.clone();
    send_lane_write(&tx, Some(2), move |_db| {
        push_lane_log(&other_log, "job2");
        release_tx.send(()).unwrap();
        Ok(())
    })
    .await;

    flush_lane_writer(&tx).await;
    assert_eq!(
        *log.lock().unwrap(),
        vec!["job2", "job1-first", "job1-second"]
    );
    drop(tx);
    worker.await.unwrap();
}

#[tokio::test]
async fn postgres_lanes_treat_a_jobless_write_as_a_barrier() {
    // The jobless write waits for job 1's held write, and job 2's write, queued
    // after it, waits for the jobless one. The release comes only after all
    // three are queued, so a job 2 write that ignored the barrier would run
    // first.
    let db = Database::open_in_memory().unwrap();
    let (tx, worker) = spawn_lane_writer(&db, 4);
    let log = LaneLog::default();
    let (release_tx, release_rx) = std::sync::mpsc::channel();

    send_lane_write(&tx, Some(1), gated_lane_op(&log, "job1", release_rx)).await;
    let barrier_log = log.clone();
    send_lane_write(&tx, None, move |_db| {
        push_lane_log(&barrier_log, "barrier");
        Ok(())
    })
    .await;
    let after_log = log.clone();
    send_lane_write(&tx, Some(2), move |_db| {
        push_lane_log(&after_log, "job2");
        Ok(())
    })
    .await;

    release_tx.send(()).unwrap();
    flush_lane_writer(&tx).await;
    assert_eq!(*log.lock().unwrap(), vec!["job1", "barrier", "job2"]);
    drop(tx);
    worker.await.unwrap();
}

#[tokio::test]
async fn postgres_lanes_commit_an_archive_after_its_jobs_earlier_writes() {
    let db = Database::open_in_memory().unwrap();
    let (tx, worker) = spawn_lane_writer(&db, 4);
    let log = LaneLog::default();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let job_id = weaver_server_base::jobs::ids::JobId(903);

    send_lane_write(
        &tx,
        Some(job_id.0),
        gated_lane_op(&log, "runtime", release_rx),
    )
    .await;
    let (committed_tx, mut committed_rx) = oneshot::channel();
    tx.send(QueuedWrite {
        queued_at: Instant::now(),
        command: DbWriteCommand::ArchiveJob {
            left: Default::default(),
            job_id,
            history: Box::new(postgres_sample_history(job_id)),
            typed_terminal_cause: None,
            committed: Some(committed_tx),
        },
    })
    .await
    .unwrap();
    // A write for another job is not held up by the archive's wait.
    let (other_tx, other_rx) = oneshot::channel();
    send_lane_write(&tx, Some(904), move |_db| {
        let _ = other_tx.send(());
        Ok(())
    })
    .await;
    other_rx.await.unwrap();

    assert!(
        committed_rx.try_recv().is_err(),
        "the archive signalled before the job's earlier write ran"
    );
    release_tx.send(()).unwrap();
    committed_rx.await.unwrap();
    assert_eq!(*log.lock().unwrap(), vec!["runtime"]);
    assert!(
        db.get_job_history(job_id.0).unwrap().is_some(),
        "the archive signalled before its row was readable"
    );
    drop(tx);
    worker.await.unwrap();
}

#[tokio::test]
async fn postgres_lanes_finish_every_taken_write_when_the_queue_closes() {
    let db = Database::open_in_memory().unwrap();
    let (tx, worker) = spawn_lane_writer(&db, 4);
    let log = LaneLog::default();
    let (release_tx, release_rx) = std::sync::mpsc::channel();

    send_lane_write(&tx, Some(1), gated_lane_op(&log, "job1", release_rx)).await;
    let second_log = log.clone();
    send_lane_write(&tx, Some(1), move |_db| {
        push_lane_log(&second_log, "job1-after");
        Ok(())
    })
    .await;
    drop(tx);
    release_tx.send(()).unwrap();
    worker.await.unwrap();
    assert_eq!(*log.lock().unwrap(), vec!["job1", "job1-after"]);
}

// An op that reports it started, then blocks until `release` fires and logs
// `entry`.
fn announced_gated_lane_op(
    log: &LaneLog,
    entry: &'static str,
    started: tokio::sync::mpsc::UnboundedSender<&'static str>,
    release: std::sync::mpsc::Receiver<()>,
) -> impl FnOnce(&Database) -> Result<(), StateError> + Send + 'static {
    let log = log.clone();
    move |_db| {
        started.send(entry).unwrap();
        release.recv().unwrap();
        push_lane_log(&log, entry);
        Ok(())
    }
}

#[test]
fn postgres_lane_tails_keep_only_lanes_with_unfinished_writes() {
    // A writer that never fully drains still forgets lanes whose last write
    // finished: one job's finished tail, one whose write panicked and dropped
    // its sender, and one still running, which alone stays.
    let counts = WriterCounts::default();
    let tail = |done| LaneNode::new(done, None);
    let mut tails = HashMap::new();
    let (finished_tx, finished_rx) = watch::channel(LaneSignal::Waiting);
    let (panicked_tx, panicked_rx) = watch::channel(LaneSignal::Waiting);
    let (running_tx, running_rx) = watch::channel(LaneSignal::Waiting);
    tails.insert(WriteLane::Job(1), tail(finished_rx));
    tails.insert(WriteLane::Job(2), tail(panicked_rx));
    tails.insert(WriteLane::Events, tail(running_rx));
    finished_tx.send(LaneSignal::Freed).unwrap();
    drop(panicked_tx);

    let mut ended = vec![WriteLane::Job(1), WriteLane::Job(2)];
    prune_lane_tails(&mut tails, &mut ended, &counts);
    assert!(ended.is_empty());
    assert_eq!(tails.len(), 1);
    assert!(tails.contains_key(&WriteLane::Events));

    // Across many jobs, each finishing before the next is taken, the table
    // never holds more than the lane still running beside them.
    for job in 10..1_000 {
        let (done_tx, done_rx) = watch::channel(LaneSignal::Waiting);
        prune_lane_tails(&mut tails, &mut ended, &counts);
        tails.insert(WriteLane::Job(job), tail(done_rx));
        assert!(tails.len() <= 2, "{} tails after job {job}", tails.len());
        done_tx.send(LaneSignal::Freed).unwrap();
        ended.push(WriteLane::Job(job));
    }
    running_tx.send(LaneSignal::Freed).unwrap();
    ended.push(WriteLane::Events);
    prune_lane_tails(&mut tails, &mut ended, &counts);
    assert!(tails.is_empty());
}

#[test]
fn pruning_looks_only_at_the_lanes_of_writes_that_ended() {
    // Ten thousand lanes with a write still running sit beside one whose
    // write ended: pruning looks at that lane alone, and leaves the rest.
    let counts = WriterCounts::default();
    let mut running = Vec::new();
    let mut tails = HashMap::new();
    for job in 0..10_000 {
        let (done_tx, done_rx) = watch::channel(LaneSignal::Waiting);
        running.push(done_tx);
        tails.insert(WriteLane::Job(job), LaneNode::new(done_rx, None));
    }
    let (done_tx, done_rx) = watch::channel(LaneSignal::Waiting);
    tails.insert(WriteLane::Events, LaneNode::new(done_rx, None));
    done_tx.send(LaneSignal::Freed).unwrap();

    let mut ended = vec![WriteLane::Events];
    prune_lane_tails(&mut tails, &mut ended, &counts);
    assert_eq!(counts.tails_pruned.load(Ordering::Relaxed), 1);
    assert_eq!(tails.len(), 10_000);
    assert!(!tails.contains_key(&WriteLane::Events));

    // With nothing ended, a take looks at no tail.
    prune_lane_tails(&mut tails, &mut ended, &counts);
    assert_eq!(counts.tails_pruned.load(Ordering::Relaxed), 1);
}

#[test]
fn overlapping_writes_on_a_lane_carry_only_the_unfinished() {
    // K writes of several lanes taken on one lane before any ends, ending in
    // every order: each take hands out a tail holding only the writes not
    // yet ended, so its depth is at most the unfinished count, and a long
    // run of them does not grow it.
    const K: usize = 4;
    fn orders(k: usize) -> Vec<Vec<usize>> {
        if k == 0 {
            return vec![Vec::new()];
        }
        let mut all = Vec::new();
        for order in orders(k - 1) {
            for at in 0..=order.len() {
                let mut order = order.clone();
                order.insert(at, k - 1);
                all.push(order);
            }
        }
        all
    }
    let lane = WriteLane::Job(1);
    for (run, order) in orders(K).into_iter().enumerate() {
        let counts = WriterCounts::default();
        let mut tails: HashMap<WriteLane, LaneTail> = HashMap::new();
        let mut ended = Vec::new();
        // Rounds of K overlapping writes, each round's writes ending in this
        // order, each left out or freeing the lane by turn.
        for round in 0..50 {
            let mut turns: Vec<Option<LaneTurn>> = Vec::new();
            for _ in 0..K {
                prune_lane_tails(&mut tails, &mut ended, &counts);
                let turn = take_turn(&mut tails, lane, &counts);
                let open = turns.iter().flatten().count() + 1;
                assert!(
                    depth(&tails[&lane]) <= open,
                    "run {run} round {round}: depth {} with {open} unfinished",
                    depth(&tails[&lane])
                );
                turns.push(Some(turn));
            }
            for (place, &at) in order.iter().enumerate() {
                let turn = turns[at].take().unwrap();
                let signal = if (place + round) % 3 == 0 {
                    LaneSignal::Freed
                } else {
                    LaneSignal::LeftOut
                };
                let _ = turn.signal.send(signal);
                ended.push(lane);
                prune_lane_tails(&mut tails, &mut ended, &counts);
                let open = turns.iter().flatten().count();
                if let Some(tail) = unfinished(tails.get(&lane).cloned()) {
                    assert!(depth(&tail) <= open, "run {run} round {round}");
                }
            }
        }
        assert!(counts.deepest_tail.load(Ordering::Relaxed) <= K);
    }
}

#[test]
fn a_lane_left_out_time_after_time_keeps_one_tail() {
    // Job 1's last write is held and never ends. Writes of several lanes,
    // each taken once the one before it has left job 1 out, are handed its
    // tail and then hand it back: the lane's tail stays that write and the
    // newest one, never a chain, and once they are gone it is the held
    // write's again.
    let counts = WriterCounts::default();
    let lane = WriteLane::Job(1);
    let (_held_tx, held) = watch::channel(LaneSignal::Waiting);
    let mut tails = HashMap::from([(lane, LaneNode::new(held.clone(), None))]);
    let mut ended = Vec::new();
    for _ in 0..1_000 {
        prune_lane_tails(&mut tails, &mut ended, &counts);
        let turn = take_turn(&mut tails, lane, &counts);
        assert!(turn.earlier.as_ref().unwrap().done.same_channel(&held));
        assert_eq!(depth(&tails[&lane]), 2);
        turn.signal.send(LaneSignal::LeftOut).unwrap();
        ended.push(lane);
    }
    prune_lane_tails(&mut tails, &mut ended, &counts);
    assert!(tails[&lane].done.same_channel(&held));
    assert_eq!(depth(&tails[&lane]), 1);
    assert_eq!(counts.deepest_tail.load(Ordering::Relaxed), 2);

    // Taken before the last has ended, they carry each other until each
    // ends; a later write waits for the held one through all of them.
    let first = take_turn(&mut tails, lane, &counts);
    let second = take_turn(&mut tails, lane, &counts);
    assert_eq!(depth(&tails[&lane]), 3);
    first.signal.send(LaneSignal::LeftOut).unwrap();
    // The next take is handed the tail cut past the write that ended.
    let third = take_turn(&mut tails, lane, &counts);
    assert_eq!(depth(&tails[&lane]), 3);
    assert!(
        third
            .earlier
            .as_ref()
            .unwrap()
            .done
            .same_channel(&second.signal.subscribe())
    );
    second.signal.send(LaneSignal::LeftOut).unwrap();
    third.signal.send(LaneSignal::LeftOut).unwrap();
    assert!(
        unlanded(tails.get(&lane).cloned())
            .unwrap()
            .done
            .same_channel(&held)
    );
    ended.extend([lane, lane, lane]);
    prune_lane_tails(&mut tails, &mut ended, &counts);
    assert_eq!(depth(&tails[&lane]), 1);
}

#[tokio::test]
async fn postgres_lanes_stop_taking_writes_at_the_cap_until_one_finishes() {
    // Two writes are taken and held, which is the cap, so the writer takes
    // nothing more: the one-slot queue keeps the third write and turns the
    // fourth away as full. Finishing one held write lets the third in.
    let db = Database::open_in_memory().unwrap();
    let (tx, worker) = spawn_capped_lane_writer(&db, 2, 2, 1);
    let log = LaneLog::default();
    let (started_tx, mut started_rx) = tokio::sync::mpsc::unbounded_channel();
    let (release_one, release_one_rx) = std::sync::mpsc::channel();
    let (release_two, release_two_rx) = std::sync::mpsc::channel();

    send_lane_write(
        &tx,
        Some(1),
        announced_gated_lane_op(&log, "job1", started_tx.clone(), release_one_rx),
    )
    .await;
    send_lane_write(
        &tx,
        Some(2),
        announced_gated_lane_op(&log, "job2", started_tx.clone(), release_two_rx),
    )
    .await;
    let mut held = vec![
        started_rx.recv().await.unwrap(),
        started_rx.recv().await.unwrap(),
    ];
    held.sort_unstable();
    assert_eq!(held, vec!["job1", "job2"]);

    let third_started = started_tx.clone();
    let third_log = log.clone();
    tx.try_send(lane_write(Some(WriteLane::Job(3)), move |_db| {
        third_started.send("job3").unwrap();
        push_lane_log(&third_log, "job3");
        Ok(())
    }))
    .unwrap_or_else(|_| panic!("the queue's one slot was taken"));
    let fourth_log = log.clone();
    let fourth = lane_write(Some(WriteLane::Job(4)), move |_db| {
        push_lane_log(&fourth_log, "job4");
        Ok(())
    });
    let Err(mpsc::error::TrySendError::Full(fourth)) = tx.try_send(fourth) else {
        panic!("the writer took a write past its cap");
    };

    release_one.send(()).unwrap();
    assert_eq!(started_rx.recv().await.unwrap(), "job3");
    // The third write left the queue, so its slot is free again.
    tx.try_send(fourth)
        .unwrap_or_else(|_| panic!("the queue stayed full after the writer took a write"));

    // Closing the queue still finishes everything in it: the held write and
    // the write still waiting in the queue.
    drop(tx);
    release_two.send(()).unwrap();
    worker.await.unwrap();
    let mut ran = log.lock().unwrap().clone();
    ran.sort_unstable();
    assert_eq!(ran, vec!["job1", "job2", "job3", "job4"]);
}

#[tokio::test]
async fn postgres_lanes_run_attribution_alongside_job_writes_but_before_the_archive() {
    let db = Database::open_in_memory().unwrap();
    let (tx, worker) = spawn_lane_writer(&db, 4);
    let log = LaneLog::default();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let job_id = weaver_server_base::jobs::ids::JobId(905);

    tx.send(lane_write(
        Some(WriteLane::ServerAttribution),
        gated_lane_op(&log, "attribution", release_rx),
    ))
    .await
    .unwrap();
    // The job's own write is not held up by the attribution checkpoint.
    let (job_write_tx, job_write_rx) = oneshot::channel();
    send_lane_write(&tx, Some(job_id.0), move |_db| {
        let _ = job_write_tx.send(());
        Ok(())
    })
    .await;
    job_write_rx.await.unwrap();

    let (committed_tx, mut committed_rx) = oneshot::channel();
    tx.send(QueuedWrite {
        queued_at: Instant::now(),
        command: DbWriteCommand::ArchiveJob {
            left: Default::default(),
            job_id,
            history: Box::new(postgres_sample_history(job_id)),
            typed_terminal_cause: None,
            committed: Some(committed_tx),
        },
    })
    .await
    .unwrap();
    // A write for another job runs while the archive waits.
    let (other_tx, other_rx) = oneshot::channel();
    send_lane_write(&tx, Some(906), move |_db| {
        let _ = other_tx.send(());
        Ok(())
    })
    .await;
    other_rx.await.unwrap();

    assert!(
        committed_rx.try_recv().is_err(),
        "the archive committed before the attribution checkpoint queued ahead of it"
    );
    release_tx.send(()).unwrap();
    committed_rx.await.unwrap();
    assert_eq!(*log.lock().unwrap(), vec!["attribution"]);
    drop(tx);
    worker.await.unwrap();
}

#[test]
fn stale_generation_insert_does_not_resurrect_deleted_job() {
    // Reproduces the invalidation race: a reader captures the cache generation
    // and reads a row, then a concurrent delete invalidates the cache before
    // the reader inserts. The generation-guarded insert must be a no-op so the
    // deleted job is not served from the cache indefinitely.
    let db = Database::open_in_memory().unwrap();
    let job_id = weaver_server_base::jobs::ids::JobId(4242);
    let row = postgres_sample_history(job_id);

    // Reader path: seed the cache (simulates an earlier populate) and capture
    // the generation *before* the delete happens. Seeding via the conditional
    // insert at the current generation exercises the same path a reader uses.
    let seed_generation = db.job_history_cache_generation();
    db.cache_job_history_at(row.clone(), seed_generation);
    let observed_generation = db.job_history_cache_generation();
    assert!(db.get_cached_job_history(job_id.0).is_some());

    // A concurrent delete invalidates the cache (bumps the generation).
    db.invalidate_job_history_cache(job_id.0);
    assert!(db.get_cached_job_history(job_id.0).is_none());

    // The reader now tries to re-cache the row it read before the delete, using
    // the stale generation. This must NOT put the deleted row back.
    db.cache_job_history_at(row.clone(), observed_generation);
    assert!(
        db.get_cached_job_history(job_id.0).is_none(),
        "stale-generation insert resurrected a deleted job in the cache"
    );

    // A fresh capture-then-insert (no intervening invalidation) still works, so
    // the guard only rejects racing inserts, not legitimate ones.
    let fresh_generation = db.job_history_cache_generation();
    db.cache_job_history_at(row, fresh_generation);
    assert!(db.get_cached_job_history(job_id.0).is_some());
}

#[test]
fn public_delete_api_wins_race_against_stale_reader_insert() {
    // Same race, driven through the public delete API (delete_job_history)
    // rather than the low-level invalidate, to confirm the committed delete's
    // invalidation defeats a stale reader re-cache captured before it.
    let db = Database::open_in_memory().unwrap();
    let job_id = weaver_server_base::jobs::ids::JobId(9191);
    let row = postgres_sample_history(job_id);

    // Persist and cache the row so the delete has something to remove.
    db.insert_job_history(&row).unwrap();
    assert!(db.get_cached_job_history(job_id.0).is_some());

    // Reader captures the generation and its stale row snapshot.
    let observed_generation = db.job_history_cache_generation();
    let stale_row = db.get_job_history(job_id.0).unwrap().expect("row present");

    // Delete commits and invalidates the cache.
    assert!(db.delete_job_history(job_id.0).unwrap());
    assert!(db.get_cached_job_history(job_id.0).is_none());

    // Stale reader insert with the pre-delete generation must be dropped.
    db.cache_job_history_at(stale_row, observed_generation);
    assert!(
        db.get_cached_job_history(job_id.0).is_none(),
        "stale reader insert resurrected a row deleted via the public API"
    );
}

#[test]
fn canonical_schema_comparison_rejects_intentional_drift() {
    let mut left = CanonicalSchema::default();
    let mut table = CanonicalTable::default();
    table.columns.insert(
        "key".to_string(),
        CanonicalColumn {
            data_type: "text".to_string(),
            not_null: true,
            default_value: None,
        },
    );
    table.primary_key = vec!["key".to_string()];
    left.tables.insert("settings".to_string(), table);

    let mut right = left.clone();
    right.tables.get_mut("settings").unwrap().columns.insert(
        "value".to_string(),
        CanonicalColumn {
            data_type: "text".to_string(),
            not_null: true,
            default_value: None,
        },
    );

    assert_ne!(left, right);
}

#[tokio::test]
async fn postgres_bulk_hot_paths_when_configured() {
    let Some((admin_pool, schema, target_url)) = create_postgres_test_schema("postgres_bulk").await
    else {
        return;
    };

    let db = Database::open_target(DatabaseTarget::PostgresUrl(target_url)).unwrap();
    let job_id = weaver_server_base::jobs::ids::JobId(314);
    let file_identities = vec![
        crate::jobs::record::ActiveFileIdentity {
            file_index: 0,
            source_filename: "archive.rar".to_string(),
            current_filename: "archive.rar".to_string(),
            canonical_filename: None,
            classification: None,
            classification_source: crate::jobs::record::FileIdentitySource::Declared,
        },
        crate::jobs::record::ActiveFileIdentity {
            file_index: 1,
            source_filename: "archive.r00".to_string(),
            current_filename: "archive.r00".to_string(),
            canonical_filename: Some("archive.part02.rar".to_string()),
            classification: None,
            classification_source: crate::jobs::record::FileIdentitySource::Probe,
        },
    ];
    db.create_active_job_with_file_identities(&postgres_sample_job(job_id), &file_identities)
        .unwrap();

    db.complete_file(job_id, 0, "archive.rar", &[0x44; 16])
        .unwrap();

    let job_events = (0..250)
        .map(|index| JobEvent {
            job_id: job_id.0,
            timestamp: 1000 + index,
            kind: StoredEventKind::of_stored(format!("EVENT_{index:03}")),
            message: format!("message {index}"),
            file_id: Some(format!("{}:{index}", job_id.0)),
        })
        .collect::<Vec<_>>();
    db.insert_job_events(&job_events).unwrap();

    let integration_events = (0..250)
        .map(|index| IntegrationEventRow {
            id: 0,
            timestamp: 2000 + index,
            kind: format!("ITEM_PROGRESS_{index:03}"),
            item_id: Some(index as u64),
            payload_json: format!("{{\"index\":{index}}}"),
        })
        .collect::<Vec<_>>();
    db.insert_integration_events(&integration_events).unwrap();

    let jobs = db.load_active_jobs().unwrap();
    let job = jobs.get(&job_id).unwrap();
    assert_eq!(job.file_identities.len(), 2);
    assert_eq!(job.file_identities.get(&0), Some(&file_identities[0]));
    assert_eq!(job.file_identities.get(&1), Some(&file_identities[1]));
    assert_eq!(job.complete_files.len(), 1);
    assert_eq!(db.get_job_events(job_id.0).unwrap().len(), 250);
    assert_eq!(
        db.list_integration_events_after(None, None, Some(300))
            .unwrap()
            .len(),
        250
    );
    drop(db);
    execute_schema_ddl(&admin_pool, format!("DROP SCHEMA {schema} CASCADE")).await;
    admin_pool.close().await;
}

// Exercise the write ops whose Postgres arms today run as guarded autocommit
// statements (converted from `run_in_transaction`) plus the bulk primitives, so
// those pg-only code paths — unreachable on the sqlite-default suite — are
// validated end to end against a real Postgres. Row effects are asserted with
// reads after each step so a failure localizes to the offending op.
#[tokio::test]
async fn postgres_converted_autocommit_ops_roundtrip_when_configured() {
    let Some((admin_pool, schema, target_url)) =
        create_postgres_test_schema("postgres_converted_autocommit").await
    else {
        return;
    };

    // A single job_id counter that never returns NULL for a boolean read via a
    // WHERE-predicate COUNT (dialect-neutral: pg accepts a bare boolean, sqlite
    // treats the 0/1 column truthily).
    let mut db = Database::open_target(DatabaseTarget::PostgresUrl(target_url.clone())).unwrap();
    db.set_encryption_key(crate::persistence::encryption::EncryptionKey::generate());

    let job_id = weaver_server_base::jobs::ids::JobId(720);

    // --- create_active_job_with_file_identities ---------------------------
    let identities = vec![
        crate::jobs::record::ActiveFileIdentity {
            file_index: 0,
            source_filename: "vol0-source.rar".to_string(),
            current_filename: "vol0-old.rar".to_string(),
            canonical_filename: None,
            classification: None,
            classification_source: crate::jobs::record::FileIdentitySource::Declared,
        },
        crate::jobs::record::ActiveFileIdentity {
            file_index: 1,
            source_filename: "vol1-source.rar".to_string(),
            current_filename: "vol1-old.rar".to_string(),
            canonical_filename: None,
            classification: None,
            classification_source: crate::jobs::record::FileIdentitySource::Declared,
        },
    ];
    db.create_active_job_with_file_identities(&postgres_sample_job(job_id), &identities)
        .unwrap();
    assert_eq!(db.load_active_jobs().unwrap().len(), 1);
    assert_eq!(
        fetch_i64(
            &db,
            "SELECT COUNT(*) AS value FROM active_file_identities WHERE job_id = {}",
            vec![SqlArg::I64(job_id.0 as i64)],
        ),
        2
    );

    // --- complete_files (bulk, includes a None md5) -----------------------
    db.complete_files(
        job_id,
        &[
            (0, "vol0-old.rar".to_string(), Some([0x11; 16])),
            (1, "vol1-old.rar".to_string(), None),
        ],
        crate::jobs::persistence::CompletedHashProvenance::Streamed,
    )
    .unwrap();
    assert_eq!(
        fetch_i64(
            &db,
            "SELECT COUNT(*) AS value FROM active_files WHERE job_id = {}",
            vec![SqlArg::I64(job_id.0 as i64)],
        ),
        2
    );
    // The None md5 must persist as NULL, not an empty/zeroed blob.
    assert_eq!(
        fetch_i64(
            &db,
            "SELECT COUNT(*) AS value FROM active_files
              WHERE job_id = {} AND file_index = {} AND md5 IS NULL",
            vec![SqlArg::I64(job_id.0 as i64), SqlArg::I64(1)],
        ),
        1
    );

    // --- save_file_identities (updates active_files.filename in place) ----
    let renamed = vec![
        crate::jobs::record::ActiveFileIdentity {
            file_index: 0,
            source_filename: "vol0-source.rar".to_string(),
            current_filename: "vol0-new.rar".to_string(),
            canonical_filename: Some("vol0.part01.rar".to_string()),
            classification: None,
            classification_source: crate::jobs::record::FileIdentitySource::Probe,
        },
        crate::jobs::record::ActiveFileIdentity {
            file_index: 1,
            source_filename: "vol1-source.rar".to_string(),
            current_filename: "vol1-new.rar".to_string(),
            canonical_filename: None,
            classification: None,
            classification_source: crate::jobs::record::FileIdentitySource::Probe,
        },
    ];
    db.save_file_identities(job_id, &renamed).unwrap();
    assert_eq!(
        fetch_text(
            &db,
            "SELECT filename AS value FROM active_files WHERE job_id = {} AND file_index = {}",
            vec![SqlArg::I64(job_id.0 as i64), SqlArg::I64(0)],
        ),
        "vol0-new.rar"
    );
    // The identity row itself must reflect the new canonical filename.
    assert_eq!(
        fetch_text(
            &db,
            "SELECT canonical_filename AS value FROM active_file_identities
              WHERE job_id = {} AND file_index = {}",
            vec![SqlArg::I64(job_id.0 as i64), SqlArg::I64(0)],
        ),
        "vol0.part01.rar"
    );

    // --- insert_api_key (execute_returning) -------------------------------
    let api_key_id = db
        .insert_api_key("converted-ops", &[0x5a; 32], CallerScope::Control)
        .unwrap();
    assert!(api_key_id > 0);
    assert_eq!(
        db.lookup_api_key(&[0x5a; 32])
            .unwrap()
            .expect("api key present")
            .id,
        api_key_id
    );
    assert_eq!(db.list_api_keys().unwrap().len(), 1);

    // --- insert_history_delete_operation with >900 targets ----------------
    // Chunked IN-list existence check + bulk multi-row target insert.
    const TARGET_COUNT: u64 = 1500;
    let target_ids: Vec<u64> = (1..=TARGET_COUNT).collect();
    for &history_id in &target_ids {
        db.insert_job_history(&postgres_sample_history(
            weaver_server_base::jobs::ids::JobId(history_id),
        ))
        .unwrap();
    }
    let operation_id = db
        .insert_history_delete_operation(&target_ids, true, true)
        .expect("history delete operation should be created");
    assert_eq!(
        fetch_i64(
            &db,
            "SELECT COUNT(*) AS value FROM async_operation_targets WHERE operation_id = {}",
            vec![SqlArg::I64(operation_id as i64)],
        ),
        TARGET_COUNT as i64
    );
    // Spot-check the first and last target rows via the typed reader; every row
    // is queued+locked immediately after insertion.
    let states = db
        .list_history_delete_row_states(&[1, TARGET_COUNT])
        .unwrap();
    assert_eq!(states.len(), 2);
    assert_eq!(states[&1].operation_id, operation_id);
    assert!(states[&1].locked && states[&1].delete_files);
    assert!(states[&TARGET_COUNT].locked);

    // --- save_file_identity (identity + filename ride one statement) ------
    let folded_identity = crate::jobs::record::ActiveFileIdentity {
        file_index: 1,
        source_filename: "vol1-source.rar".to_string(),
        current_filename: "vol1-final.rar".to_string(),
        canonical_filename: Some("vol1.part02.rar".to_string()),
        classification: None,
        classification_source: crate::jobs::record::FileIdentitySource::Probe,
    };
    db.save_file_identity(job_id, &folded_identity).unwrap();
    assert_eq!(
        fetch_text(
            &db,
            "SELECT filename AS value FROM active_files WHERE job_id = {} AND file_index = {}",
            vec![SqlArg::I64(job_id.0 as i64), SqlArg::I64(1)],
        ),
        "vol1-final.rar"
    );
    assert_eq!(
        fetch_text(
            &db,
            "SELECT canonical_filename AS value FROM active_file_identities
              WHERE job_id = {} AND file_index = {}",
            vec![SqlArg::I64(job_id.0 as i64), SqlArg::I64(1)],
        ),
        "vol1.part02.rar"
    );
    // Absent job: the shared FOR KEY SHARE guard no-ops both halves.
    let folded_absent_job = weaver_server_base::jobs::ids::JobId(999_721);
    db.save_file_identity(folded_absent_job, &folded_identity)
        .unwrap();
    assert_eq!(
        fetch_i64(
            &db,
            "SELECT COUNT(*) AS value FROM active_file_identities WHERE job_id = {}",
            vec![SqlArg::I64(folded_absent_job.0 as i64)],
        ),
        0
    );

    drop(db);
    execute_schema_ddl(&admin_pool, format!("DROP SCHEMA {schema} CASCADE")).await;
    admin_pool.close().await;
}

#[tokio::test]
async fn postgres_archive_and_delete_wait_on_active_job_lock_when_configured() {
    let Some((admin_pool, schema, target_url)) =
        create_postgres_test_schema("postgres_archive_delete_lock").await
    else {
        return;
    };

    let db = Database::open_target(DatabaseTarget::PostgresUrl(target_url.clone())).unwrap();

    for (job_id, operation) in [
        (weaver_server_base::jobs::ids::JobId(601), "archive"),
        (weaver_server_base::jobs::ids::JobId(602), "delete"),
    ] {
        db.create_active_job(&postgres_sample_job(job_id)).unwrap();
        db.complete_file(job_id, 0, "f.rar", &[0; 16]).unwrap();

        let lock_pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .connect(&target_url)
            .await
            .unwrap();
        let mut lock_tx = lock_pool.begin().await.unwrap();
        sqlx::query("SELECT 1 FROM active_jobs WHERE job_id = $1 FOR UPDATE")
            .bind(job_id.0 as i64)
            .execute(&mut *lock_tx)
            .await
            .unwrap();

        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let operation_db = db.clone();
        let history = postgres_sample_history(job_id);
        std::thread::spawn(move || {
            let result = if operation == "archive" {
                operation_db.archive_job(job_id, &history)
            } else {
                operation_db.delete_active_job(job_id)
            };
            let _ = done_tx.send(result);
        });

        std::thread::sleep(Duration::from_millis(200));
        assert!(
            done_rx.try_recv().is_err(),
            "{operation} should wait for the parent row lock"
        );

        lock_tx.commit().await.unwrap();
        lock_pool.close().await;
        done_rx.recv().unwrap().unwrap();

        assert_eq!(
            fetch_i64(
                &db,
                "SELECT COUNT(*) AS value FROM active_jobs WHERE job_id = {}",
                vec![SqlArg::I64(job_id.0 as i64)],
            ),
            0
        );
        assert_eq!(
            fetch_i64(
                &db,
                "SELECT COUNT(*) AS value FROM active_files WHERE job_id = {}",
                vec![SqlArg::I64(job_id.0 as i64)],
            ),
            0
        );
    }

    drop(db);
    execute_schema_ddl(&admin_pool, format!("DROP SCHEMA {schema} CASCADE")).await;
    admin_pool.close().await;
}

#[tokio::test]
async fn postgres_job_lane_writes_keep_order_and_archive_last_when_configured() {
    let Some((admin_pool, schema, target_url)) =
        create_postgres_test_schema("postgres_job_lanes").await
    else {
        return;
    };

    let db = Database::open_target(DatabaseTarget::PostgresUrl(target_url)).unwrap();
    let jobs = [701_u64, 702, 703, 704];
    for job_id in jobs {
        db.create_active_job(&postgres_sample_job(weaver_server_base::jobs::ids::JobId(
            job_id,
        )))
        .unwrap();
    }
    // Interleaved across jobs, as the pipeline queues them; each job's own
    // events must still land in the order they were queued.
    for step in 0..25_i64 {
        for job_id in jobs {
            db.try_queue_job_write(
                weaver_server_base::jobs::ids::JobId(job_id),
                WriteLabel::Test,
                move |db| {
                    db.insert_job_event(
                        job_id,
                        step,
                        StoredEventKind::of_stored(format!("S{step:02}")),
                        "lane",
                        None,
                    )
                },
            )
            .unwrap();
        }
    }
    let job_id = weaver_server_base::jobs::ids::JobId(jobs[0]);
    let committed = db
        .try_queue_archive_job_with_terminal_cause(job_id, postgres_sample_history(job_id), None)
        .unwrap();
    committed.await.unwrap();
    assert!(db.get_job_history(job_id.0).unwrap().is_some());
    assert_eq!(
        db.get_job_events(job_id.0).unwrap().len(),
        25,
        "the archive committed before the job's earlier writes"
    );

    db.flush_write_queue().await.unwrap();
    let expected: Vec<String> = (0..25).map(|step| format!("S{step:02}")).collect();
    for job_id in jobs {
        let kinds: Vec<String> = db
            .get_job_events(job_id)
            .unwrap()
            .into_iter()
            .map(|event| event.kind.as_str().to_string())
            .collect();
        assert_eq!(kinds, expected, "job {job_id} writes applied out of order");
    }

    drop(db);
    execute_schema_ddl(&admin_pool, format!("DROP SCHEMA {schema} CASCADE")).await;
    admin_pool.close().await;
}

// Five archives the database had no room for are kept, in the order they
// came, with nothing written, and the listener is told of each job once. A
// pass tries the test cap of two, in order: the first is refused again and
// stays first, with nothing said of it; the second is written and let go;
// and the listener is told where the next pass starts, as more remain and
// the pass wrote one. In the next pass one fails for another reason and is
// let go as not written, its sender dropped. A pass that writes none says
// nothing. The last pass writes the two still kept, in the order they came.
#[tokio::test]
async fn kept_archives_are_tried_again_in_order_a_capped_pass_at_a_time() {
    use super::ArchiveNews::{Kept, LetGo, More};
    use std::sync::atomic::Ordering;
    let no_room = || crate::StateError::OutOfSpace(NoRoom::Full);
    let refuse = |error| super::ARCHIVE_REFUSED.lock().unwrap().push_back(error);
    let written = || super::ARCHIVES_WRITTEN.load(Ordering::Relaxed);
    let db = Database::open_in_memory().unwrap();
    let news = Arc::new(Mutex::new(Vec::new()));
    db.hear_archive_news({
        let news = Arc::clone(&news);
        move |said| news.lock().unwrap().push(said)
    });
    let told = || std::mem::take(&mut *news.lock().unwrap());
    let jobs = [801_u64, 802, 803, 804, 805].map(weaver_server_base::jobs::ids::JobId);
    let mut committed = std::collections::VecDeque::new();
    for job_id in jobs {
        db.create_active_job(&postgres_sample_job(job_id)).unwrap();
        refuse(no_room());
        committed.push_back(
            db.try_queue_archive_job_with_terminal_cause(
                job_id,
                postgres_sample_history(job_id),
                None,
            )
            .unwrap(),
        );
    }
    db.flush_write_queue().await.unwrap();
    assert_eq!(db.kept_archive_jobs(), jobs);
    assert_eq!(told(), jobs.map(Kept));
    assert_eq!(written(), 0);
    for committed in &mut committed {
        assert!(committed.try_recv().is_err(), "nothing committed");
    }
    let mut done = |at: usize| committed.remove(at).unwrap();

    // 801 is refused again, 802 is written; 803 on are past the cap.
    refuse(no_room());
    db.retry_kept_archives(0);
    db.flush_write_queue().await.unwrap();
    assert_eq!(db.kept_archive_jobs(), [jobs[0], jobs[2], jobs[3], jobs[4]]);
    let let_go = |job_id, written| LetGo { job_id, written };
    assert_eq!(told(), [let_go(jobs[1], true), More { from: 1 }]);
    assert_eq!(written(), 1);
    done(1).await.unwrap();

    // 803 fails for another reason and is lost; 804 is written.
    refuse(crate::StateError::Database(StoreFault::injected(
        "the row is malformed",
    )));
    db.retry_kept_archives(1);
    db.flush_write_queue().await.unwrap();
    assert_eq!(db.kept_archive_jobs(), [jobs[0], jobs[4]]);
    assert_eq!(
        told(),
        [
            let_go(jobs[2], false),
            let_go(jobs[3], true),
            More { from: 1 }
        ]
    );
    assert!(done(1).await.is_err(), "its sender is dropped");
    done(1).await.unwrap();
    assert!(db.get_job_history(jobs[2].0).unwrap().is_none());

    // 805 is refused again: the pass wrote none and says nothing.
    refuse(no_room());
    db.retry_kept_archives(1);
    db.flush_write_queue().await.unwrap();
    assert_eq!(db.kept_archive_jobs(), [jobs[0], jobs[4]]);
    assert_eq!(told(), []);
    assert_eq!(written(), 2);

    // The next ring starts at the front and writes both.
    db.retry_kept_archives(0);
    db.flush_write_queue().await.unwrap();
    assert!(db.kept_archive_jobs().is_empty());
    assert_eq!(told(), [let_go(jobs[0], true), let_go(jobs[4], true)]);
    assert_eq!(written(), 4);
    done(0).await.unwrap();
    done(0).await.unwrap();
    for job_id in [jobs[0], jobs[1], jobs[3], jobs[4]] {
        assert!(db.get_job_history(job_id.0).unwrap().is_some());
    }
    // A pass over an empty list writes nothing and says nothing.
    db.retry_kept_archives(0);
    db.flush_write_queue().await.unwrap();
    assert_eq!((told(), written()), (Vec::new(), 4));
}

// Only want of room on a SQLite database keeps an archive. A Postgres
// server's disk cannot be read from here: an archive it refuses with its
// disk-full state is not kept, and neither is any other failure anywhere.
#[test]
fn an_archive_postgres_has_no_room_for_is_not_kept() {
    let no_room = crate::StateError::OutOfSpace(NoRoom::Full);
    let other = crate::StateError::Database(StoreFault::injected("the row is malformed"));
    let postgres = DatabaseTarget::PostgresUrl("postgres://localhost/weaver".into());
    let sqlite = DatabaseTarget::SqlitePath(PathBuf::from("/config/weaver.db"));
    assert!(super::keeps_archive(&sqlite, &no_room));
    assert!(!super::keeps_archive(&postgres, &no_room));
    assert!(!super::keeps_archive(&sqlite, &other));
    assert!(!super::keeps_archive(&postgres, &other));
}

#[tokio::test]
async fn schema_parity_when_postgres_configured() {
    let Some((admin_pool, schema, target_url)) = create_postgres_test_schema("schema_parity").await
    else {
        return;
    };

    let sqlite_db = Database::open_in_memory().unwrap();
    let postgres_db = Database::open_target(DatabaseTarget::PostgresUrl(target_url)).unwrap();
    let mut sqlite_schema = extract_canonical_schema(&sqlite_db);
    let postgres_schema = extract_canonical_schema(&postgres_db);
    align_sqlite_booleans(&mut sqlite_schema, &postgres_schema);

    assert_eq!(
        sqlite_schema, postgres_schema,
        "SQLite/Postgres canonical schema drift:\nSQLite:\n{sqlite_schema:#?}\nPostgres:\n{postgres_schema:#?}"
    );

    drop(postgres_db);
    execute_schema_ddl(&admin_pool, format!("DROP SCHEMA {schema} CASCADE")).await;
    admin_pool.close().await;
}

#[tokio::test]
async fn postgres_executor_runs_sync_calls_concurrently_when_configured() {
    let Some((admin_pool, schema, target_url)) =
        create_postgres_test_schema("postgres_executor_concurrency").await
    else {
        return;
    };

    if postgres_db_concurrency_from_env() < 4 {
        eprintln!(
            "skipping postgres executor concurrency test; WEAVER_POSTGRES_DB_CONCURRENCY is below 4"
        );
        execute_schema_ddl(&admin_pool, format!("DROP SCHEMA {schema} CASCADE")).await;
        admin_pool.close().await;
        return;
    }

    // Prove concurrency with a barrier rather than a stopwatch: the test holds
    // an exclusive advisory lock, and each call blocks on the shared form of
    // it. All four calls only show up as waiters at once when the executor
    // runs them concurrently; a serialized executor never gets there.
    let barrier_key = schema
        .bytes()
        .fold(0xcbf2_9ce4_8422_2325_u64, |hash, byte| {
            (hash ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3)
        }) as i64
        & 0x7fff_ffff;
    let lock_pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .connect(&target_url)
        .await
        .unwrap();
    let mut lock_tx = lock_pool.begin().await.unwrap();
    sqlx::query("SELECT pg_advisory_xact_lock($1)")
        .bind(barrier_key)
        .execute(&mut *lock_tx)
        .await
        .unwrap();

    let db = Database::open_target(DatabaseTarget::PostgresUrl(target_url)).unwrap();
    let handles = (0..4)
        .map(|_| {
            let db = db.clone();
            std::thread::spawn(move || {
                let datastore = db.datastore();
                db.run_sql_blocking(async move {
                    SqlRuntime::fetch_optional(
                        datastore.read_exec(),
                        "SELECT pg_advisory_xact_lock_shared({})",
                        &[SqlArg::I64(barrier_key)],
                    )
                    .await?;
                    Ok(())
                })
                .unwrap();
            })
        })
        .collect::<Vec<_>>();

    // Wait for all four calls to be parked on the lock at the same time. The
    // runner bounds this wait if the executor serializes them.
    loop {
        let waiting: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM pg_locks \
             WHERE locktype = 'advisory' AND NOT granted \
               AND database = (SELECT oid FROM pg_database WHERE datname = current_database()) \
               AND classid = 0 AND objid::bigint = $1 AND objsubid = 1",
        )
        .bind(barrier_key)
        .fetch_one(&admin_pool)
        .await
        .unwrap();
        if waiting == 4 {
            break;
        }
        // PostgreSQL has no notification for a lock wait, so the lock table is
        // read again; each read is a round trip, and nothing here waits on
        // elapsed time.
        tokio::task::yield_now().await;
    }

    lock_tx.commit().await.unwrap();
    lock_pool.close().await;
    for handle in handles {
        handle.join().unwrap();
    }

    drop(db);
    execute_schema_ddl(&admin_pool, format!("DROP SCHEMA {schema} CASCADE")).await;
    admin_pool.close().await;
}

#[tokio::test]
async fn postgres_runtime_smoke_when_configured() {
    let Some((admin_pool, schema, target_url)) =
        create_postgres_test_schema("postgres_smoke").await
    else {
        return;
    };

    let mut db = Database::open_target(DatabaseTarget::PostgresUrl(target_url)).unwrap();
    // The config below carries server/RSS passwords; storing secrets requires an
    // encryption key (see encryption::encrypt_secret_for_write), so provide an ephemeral one
    // exactly as the runtime setup does.
    db.set_encryption_key(crate::persistence::encryption::EncryptionKey::generate());
    assert_json_arg_binds_as_text(&db);

    let latest_version = fetch_i64(
        &db,
        "SELECT MAX(version) AS value FROM _sqlx_migrations",
        vec![],
    );
    assert_eq!(latest_version, current_schema_version());
    assert_eq!(db.schema_version().unwrap(), current_schema_version());
    assert_eq!(
        fetch_text(
            &db,
            "SELECT current_setting('synchronous_commit') AS value",
            vec![],
        ),
        "off",
        "weaver postgres sessions must run asynchronous commit, matching the \
         SQLite synchronous=NORMAL durability posture"
    );
    assert_eq!(
        fetch_text(
            &db,
            "SELECT runtime_version AS value FROM _sqlx_migrations WHERE version = {}",
            vec![SqlArg::I64(current_schema_version())],
        ),
        env!("CARGO_PKG_VERSION")
    );
    assert_eq!(
        fetch_i64(
            &db,
            "SELECT COUNT(*) AS value FROM _sqlx_migrations
              WHERE version = {} AND error_message IS NULL",
            vec![SqlArg::I64(current_schema_version())],
        ),
        1
    );

    db.set_setting("postgres_smoke", "ok").unwrap();
    assert_eq!(
        db.get_setting("postgres_smoke").unwrap(),
        Some("ok".to_string())
    );

    let config = Config {
        upload_cap: None,
        seeding: None,
        torrent: Default::default(),
        posting: Default::default(),
        data_dir: "/tmp/weaver-pg".to_string(),
        hardware_profile: None,
        intermediate_dir: Some("/tmp/weaver-pg/intermediate".to_string()),
        complete_dir: Some("/tmp/weaver-pg/complete".to_string()),
        servers: vec![ServerConfig {
            id: 7,
            host: "news.example.com".to_string(),
            port: 563,
            tls: true,
            username: Some("user".to_string()),
            password: Some("pass".to_string()),
            connections: 12,
            active: true,
            supports_pipelining: true,
            pipelining_depth: None,
            tls_name_mismatch_certificate_der: None,
            posting_allowed: false,
            priority: 2,
            backfill: false,
            retention_days: 0,
            max_download_speed: 3_000_000,
            download_quota: crate::servers::ServerDownloadQuotaConfig {
                enabled: true,
                limit_bytes: 20_000_000,
                period: crate::servers::ServerDownloadQuotaPeriod::Weekly,
                reset_time_minutes_local: 120,
                weekly_reset_weekday: QuotaWeekday::Thu,
                monthly_reset_day: 10,
            },
            tls_ca_cert: Some(PathBuf::from("/tmp/ca.pem")),
        }],
        categories: vec![CategoryConfig {
            share_dest: None,
            incomplete: Default::default(),
            content_layout: None,
            upload_cap: Default::default(),
            seeding: None,
            torrent_route: false,
            unpack: None,
            id: 3,
            name: "TV".to_string(),
            dest_dir: Some("/media/tv".to_string()),
            aliases: "television,tv-*".to_string(),
        }],
        retry: Some(RetryOverrides {
            max_retries: Some(9),
            base_delay_secs: Some(4.0),
            multiplier: Some(1.5),
        }),
        bandwidth: crate::proxies::Bandwidth {
            download_bps: Some(12_345),
            upload_bps: None,
            split: Some(crate::bandwidth::BandwidthSplit { usenet_pct: 70 }),
        },
        cleanup_after_extract: Some(false),
        delete_failed_job_files: None,
        history_retention_days: None,
        propagation_delay_secs: Some(0),
        max_concurrent_nzbs: None,
        watch_folder: weaver_server_ingest::watch_folder::WatchFolderConfig::default(),
        duplicate_policy: Default::default(),
        direct_store: None,
        delivery_naming: None,
        metrics: Default::default(),
        config_path: None,
    };
    db.save_config(&config).unwrap();
    let loaded_config = db.load_config().unwrap();
    assert_eq!(loaded_config.data_dir, config.data_dir);
    assert_eq!(loaded_config.intermediate_dir, config.intermediate_dir);
    assert_eq!(loaded_config.complete_dir, config.complete_dir);
    assert_eq!(loaded_config.bandwidth, config.bandwidth);
    assert_eq!(loaded_config.cleanup_after_extract, Some(false));
    assert_eq!(loaded_config.servers.len(), 1);
    assert_eq!(loaded_config.servers[0].host, "news.example.com");
    assert_eq!(loaded_config.servers[0].max_download_speed, 3_000_000);
    assert!(loaded_config.servers[0].download_quota.enabled);
    assert_eq!(
        loaded_config.servers[0].download_quota.limit_bytes,
        20_000_000
    );
    assert_eq!(
        loaded_config.servers[0].download_quota.period,
        crate::servers::ServerDownloadQuotaPeriod::Weekly
    );
    assert_eq!(loaded_config.servers[0].password.as_deref(), Some("pass"));
    assert_eq!(
        loaded_config.servers[0].tls_ca_cert.as_deref(),
        Some(PathBuf::from("/tmp/ca.pem").as_path())
    );
    assert_eq!(loaded_config.categories.len(), 1);
    assert_eq!(loaded_config.categories[0].name, "TV");
    assert_eq!(db.next_server_id().unwrap(), 8);
    assert_eq!(db.next_category_id().unwrap(), 4);

    execute(
        &db,
        "INSERT INTO servers
            (id, host, port, tls, connections, active, supports_pipelining,
             priority, backfill, retention_days)
         VALUES ({}, {}, {}, {}, {}, {}, {}, {}, {}, {})",
        vec![
            SqlArg::I64(8),
            SqlArg::Text("legacy-defaults.example.com".to_string()),
            SqlArg::I64(119),
            SqlArg::Bool(false),
            SqlArg::I64(2),
            SqlArg::Bool(false),
            SqlArg::Bool(false),
            SqlArg::I64(0),
            SqlArg::Bool(false),
            SqlArg::I64(0),
        ],
    );
    let defaulted_server = db
        .list_servers()
        .unwrap()
        .into_iter()
        .find(|server| server.id == 8)
        .unwrap();
    assert_eq!(defaulted_server.max_download_speed, 0);
    assert_eq!(
        defaulted_server.download_quota,
        crate::servers::ServerDownloadQuotaConfig::default()
    );

    let tls_diagnostics = crate::servers::ServerTlsDiagnostics {
        server_id: 8,
        cipher_suite: "TLS_AES_128_GCM_SHA256".to_string(),
        honors_client_cipher_order: Some(true),
        probed_at: chrono::DateTime::from_timestamp(1_700_000_321, 0).unwrap(),
    };
    db.upsert_server_tls_diagnostics(&tls_diagnostics).unwrap();
    assert_eq!(
        db.server_tls_diagnostics(8).unwrap(),
        Some(tls_diagnostics.clone())
    );
    let reprobed = crate::servers::ServerTlsDiagnostics {
        cipher_suite: "TLS_CHACHA20_POLY1305_SHA256".to_string(),
        honors_client_cipher_order: None,
        ..tls_diagnostics
    };
    db.upsert_server_tls_diagnostics(&reprobed).unwrap();
    assert_eq!(
        db.list_server_tls_diagnostics()
            .unwrap()
            .into_iter()
            .filter(|diagnostics| diagnostics.server_id == 8)
            .collect::<Vec<_>>(),
        vec![reprobed]
    );
    assert!(db.delete_server(8).unwrap());
    assert_eq!(db.server_tls_diagnostics(8).unwrap(), None);
    assert!(!db.delete_server_tls_diagnostics(8).unwrap());

    let rss_feed = RssFeedRow {
        scripts: Vec::new(),
        id: 1,
        name: "Feed 1".to_string(),
        url: "https://example.com/feed.xml".to_string(),
        enabled: true,
        poll_interval_secs: 900,
        username: Some("rss-user".to_string()),
        password: Some("rss-pass".to_string()),
        default_category: Some("TV".to_string()),
        default_metadata: vec![("source".to_string(), "rss".to_string())],
        etag: Some("etag".to_string()),
        last_modified: Some("Mon, 01 Jan 2024 00:00:00 GMT".to_string()),
        last_polled_at: Some(100),
        last_success_at: Some(90),
        last_error: None,
        last_fault: None,
        consecutive_failures: 0,
    };
    db.insert_rss_feed(&rss_feed).unwrap();
    assert_eq!(db.get_rss_feed(1).unwrap(), Some(rss_feed.clone()));

    let rss_rule = RssRuleRow {
        id: 10,
        feed_id: 1,
        sort_order: 0,
        enabled: true,
        action: RssRuleAction::Accept,
        title_regex: Some("Example".to_string()),
        item_categories: vec!["tv".to_string()],
        min_size_bytes: Some(100),
        max_size_bytes: Some(1000),
        category_override: Some("TV".to_string()),
        metadata: vec![("quality".to_string(), "hd".to_string())],
    };
    db.insert_rss_rule(&rss_rule).unwrap();
    assert_eq!(db.list_rss_rules(1).unwrap(), vec![rss_rule]);

    let rss_seen_item = RssSeenItemRow {
        feed_id: 1,
        item_id: "guid-1".to_string(),
        item_title: "Example".to_string(),
        published_at: Some(123),
        size_bytes: Some(456),
        decision: crate::RssSeenDecision::Accepted,
        seen_at: 1000,
        job_id: Some(42),
        item_url: Some("https://example.com/item.nzb".to_string()),
        error: None,
    };
    db.insert_rss_seen_item(&rss_seen_item).unwrap();
    assert!(db.rss_seen_item_exists(1, "guid-1").unwrap());
    // The item's id is stored, and listed, as its seen key: a digest, since
    // a feed's id is often a link that carries a passkey.
    use crate::rss::persistence::{SeenId, seen_item_key};
    assert_eq!(
        db.list_rss_seen_items(Some(1), Some(10)).unwrap(),
        vec![RssSeenItemRow {
            item_id: seen_item_key(SeenId::Id("guid-1")),
            ..rss_seen_item
        }]
    );

    db.add_bandwidth_usage_minute(100, 10).unwrap();
    db.add_bandwidth_usage_minute(100, 5).unwrap();
    db.add_bandwidth_usage_minute(101, 20).unwrap();
    assert_eq!(db.sum_bandwidth_usage_minutes(100, 102).unwrap(), 35);
    assert_eq!(db.sum_bandwidth_usage_minutes(102, 103).unwrap(), 0);
    assert_eq!(db.reserve_next_job_id().unwrap().0, 10_000);

    let api_key_id = db
        .insert_api_key("integration", &[0x31_u8; 32], CallerScope::Control)
        .unwrap();
    assert!(api_key_id > 0);

    let job_id = weaver_server_base::jobs::ids::JobId(42);
    db.create_active_job(&ActiveJob {
        job_id,
        nzb_hash: [0xA5; 32],
        nzb_path: PathBuf::from("/tmp/postgres-smoke.nzb"),
        nzb_zstd: crate::ingest::compress_nzb_bytes(
            br#"<?xml version="1.0"?><nzb xmlns="http://www.newzbin.com/DTD/2003/nzb"/>"#,
        )
        .unwrap(),
        output_dir: Location::local(PathBuf::from("/tmp/postgres-smoke")),
        created_at: 1_700_000_000,
        category: Some("smoke".to_string()),
        metadata: vec![("engine".to_string(), "postgres".to_string())],
        status: crate::jobs::model::ActiveStatus::Queued,
        download_state: crate::jobs::model::DownloadState::Queued,
        post_state: crate::jobs::model::PostState::Idle,
        run_state: crate::jobs::model::RunState::Active,
        paused_resume_status: None,
        paused_resume_download_state: None,
        paused_resume_post_state: None,
        password_override: None,
        supplied_password_candidates: Vec::new(),
    })
    .unwrap();
    assert_eq!(db.load_active_jobs().unwrap().len(), 1);

    db.archive_job(
        job_id,
        &JobHistoryRow {
            output_share: None,
            failure: None,
            protocol: crate::jobs::Protocol::Nzb,
            job_id: job_id.0,
            job_hash: Some(vec![0xA5; 32]),
            name: "postgres-smoke".to_string(),
            status: HistoryStatus::Complete,
            failure_cause: None,
            error_message: None,
            total_bytes: 123,
            downloaded_bytes: 123,
            optional_recovery_bytes: 0,
            optional_recovery_downloaded_bytes: 0,
            failed_bytes: 0,
            health: 1000,
            category: Some("smoke".to_string()),
            output_dir: Some("/tmp/postgres-smoke".to_string()),
            nzb_path: Some("/tmp/postgres-smoke.nzb".to_string()),
            created_at: 1_700_000_000,
            completed_at: 1_700_000_100,
            metadata: [("engine".to_string(), "postgres".to_string())].into(),
            server_attribution: None,
            archived_at: None,
        },
    )
    .unwrap();
    assert!(db.load_active_jobs().unwrap().is_empty());
    assert!(db.get_job_history(job_id.0).unwrap().is_some());

    let usage_updated_at = chrono::DateTime::from_timestamp(1_700_000_123, 0).unwrap();
    let usage = crate::servers::ServerDownloadUsage {
        server_id: 7,
        lifetime_bytes: 8_000,
        quota_baseline_bytes: 3_000,
        window_start: Some(chrono::DateTime::from_timestamp(1_700_000_000, 0).unwrap()),
        window_end: Some(chrono::DateTime::from_timestamp(1_700_086_400, 0).unwrap()),
        updated_at: usage_updated_at,
    };
    db.upsert_server_download_usage(&usage).unwrap();
    assert_eq!(db.server_download_usage(7).unwrap(), Some(usage));
    let reset_usage = db.reset_server_download_usage(7).unwrap();
    assert_eq!(reset_usage.lifetime_bytes, 8_000);
    assert_eq!(reset_usage.quota_baseline_bytes, 8_000);
    assert_eq!(reset_usage.used_bytes(), 0);
    assert!(db.delete_server(7).unwrap());
    assert_eq!(db.server_download_usage(7).unwrap(), None);

    let backup_path = tempfile::NamedTempFile::new().unwrap();
    let backup = db.export_stable_state(backup_path.path()).unwrap();
    assert_eq!(backup.max_job_id, job_id.0);
    let portable = Database::open(backup_path.path()).unwrap();
    assert!(portable.get_job_history(job_id.0).unwrap().is_some());
    drop(portable);

    drop(db);
    execute_schema_ddl(&admin_pool, format!("DROP SCHEMA {schema} CASCADE")).await;
    admin_pool.close().await;
}

// A database of its own on the server WEAVER_TEST_POSTGRES_URL names, with
// pg_trgm installed in schema `trgm_home` and an empty schema `app`, as
// (admin pool on the server, database name, admin pool on the database, URL
// of the database); none when the variable names no server. pg_trgm exists
// once per database, so a test that places it needs a database of its own.
async fn create_postgres_trgm_database(
    test_name: &str,
) -> Option<(sqlx::PgPool, String, sqlx::PgPool, String)> {
    let Ok(base_url) = std::env::var("WEAVER_TEST_POSTGRES_URL") else {
        eprintln!("skipping {test_name}; WEAVER_TEST_POSTGRES_URL is not set");
        return None;
    };
    if base_url.trim().is_empty() {
        eprintln!("skipping {test_name}; WEAVER_TEST_POSTGRES_URL is empty");
        return None;
    }
    let suffix = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let database = format!("weaver_test_{test_name}_{}_{suffix}", std::process::id());
    let server = connect_admin(&base_url).await;
    execute_schema_ddl(&server, format!("CREATE DATABASE {database}")).await;

    let (head, query) = match base_url.split_once('?') {
        Some((head, query)) => (head, Some(query)),
        None => (base_url.as_str(), None),
    };
    let authority = head.find("://").map_or(0, |at| at + 3);
    let path = head[authority..]
        .find('/')
        .map_or(head.len(), |at| authority + at);
    let mut url = format!("{}/{database}", &head[..path]);
    if let Some(query) = query {
        url.push('?');
        url.push_str(query);
    }
    let admin = connect_admin(&url).await;
    for ddl in [
        "CREATE SCHEMA trgm_home",
        "CREATE EXTENSION pg_trgm SCHEMA trgm_home",
        "CREATE SCHEMA app",
    ] {
        execute_schema_ddl(&admin, ddl.to_string()).await;
    }
    Some((server, database, admin, url))
}

// Drops the database `create_postgres_trgm_database` made, then `role`.
async fn drop_postgres_trgm_database(
    server: sqlx::PgPool,
    database: String,
    admin: sqlx::PgPool,
    role: Option<&str>,
) {
    admin.close().await;
    execute_schema_ddl(&server, format!("DROP DATABASE {database} WITH (FORCE)")).await;
    if let Some(role) = role {
        execute_schema_ddl(&server, format!("DROP ROLE {role}")).await;
    }
    server.close().await;
}

// `url` with the session options `options`, each `-c name=value`.
fn postgres_url_with_options(url: &str, options: &[(&str, &str)]) -> String {
    let separator = if url.contains('?') { '&' } else { '?' };
    let options = options
        .iter()
        .map(|(name, value)| format!("-c{name}%3D{value}"))
        .collect::<Vec<_>>()
        .join("%20");
    format!("{url}{separator}options={options}")
}

// History rows searched for `search`, by name.
fn history_search_names(db: &Database, search: &str) -> Vec<String> {
    db.list_job_history(&crate::history::model::HistoryFilter {
        name_contains: Some(search.to_string()),
        ..Default::default()
    })
    .unwrap()
    .into_iter()
    .map(|row| row.name)
    .collect()
}

fn insert_searchable_history(db: &Database) {
    let mut row = postgres_sample_history(weaver_server_base::jobs::ids::JobId(1));
    row.name = "The.Expanse.S01E01.1080p".to_string();
    db.insert_job_history(&row).unwrap();
}

// pg_trgm installed in a schema off the connection's search path: the
// database opens, the trigram match and index are made through that schema,
// and the History search finds a close spelling.
#[tokio::test]
async fn postgres_history_search_uses_pg_trgm_off_the_search_path_when_configured() {
    let Some((server, database, admin, url)) = create_postgres_trgm_database("trgm_off_path").await
    else {
        return;
    };
    let url = postgres_url_with_options(&url, &[("search_path", "app")]);
    let db = Database::open_target(DatabaseTarget::PostgresUrl(url)).unwrap();
    insert_searchable_history(&db);

    assert_eq!(
        history_search_names(&db, "expanse"),
        vec!["The.Expanse.S01E01.1080p".to_string()]
    );
    assert_eq!(
        history_search_names(&db, "the expanze"),
        vec!["The.Expanse.S01E01.1080p".to_string()],
        "a close spelling is found through pg_trgm"
    );
    assert!(history_search_names(&db, "firefly").is_empty());
    assert_eq!(
        fetch_text(
            &db,
            "SELECT indexdef AS value FROM pg_indexes
              WHERE schemaname = 'app' AND indexname = 'idx_job_history_search_key_trgm'",
            vec![],
        ),
        "CREATE INDEX idx_job_history_search_key_trgm ON app.job_history \
         USING gin (search_key trgm_home.gin_trgm_ops)"
    );

    drop(db);
    drop_postgres_trgm_database(server, database, admin, None).await;
}

// pg_trgm installed in a schema the database role cannot use: the database
// opens and the History search matches exact text only.
#[tokio::test]
async fn postgres_history_search_without_pg_trgm_access_matches_exact_text_when_configured() {
    let Some((server, database, admin, url)) = create_postgres_trgm_database("trgm_no_usage").await
    else {
        return;
    };
    let role = format!("{database}_role");
    for ddl in [
        format!("CREATE ROLE {role} NOLOGIN"),
        format!("ALTER SCHEMA app OWNER TO {role}"),
        "REVOKE ALL ON SCHEMA trgm_home FROM PUBLIC".to_string(),
    ] {
        execute_schema_ddl(&admin, ddl).await;
    }
    let url = postgres_url_with_options(&url, &[("role", &role), ("search_path", "app")]);
    let db = Database::open_target(DatabaseTarget::PostgresUrl(url)).unwrap();
    assert_eq!(
        fetch_text(&db, "SELECT current_user AS value", vec![]),
        role
    );
    insert_searchable_history(&db);

    assert_eq!(
        history_search_names(&db, "expanse"),
        vec!["The.Expanse.S01E01.1080p".to_string()]
    );
    assert!(
        history_search_names(&db, "the expanze").is_empty(),
        "without pg_trgm the search matches exact text only"
    );
    assert_eq!(
        fetch_i64(
            &db,
            "SELECT COUNT(*) AS value FROM pg_indexes
              WHERE indexname = 'idx_job_history_search_key_trgm'",
            vec![],
        ),
        0
    );

    drop(db);
    drop_postgres_trgm_database(server, database, admin, Some(&role)).await;
}

#[tokio::test]
async fn postgres_reserve_next_job_id_is_unique_under_concurrency_when_configured() {
    let Some((admin_pool, schema, target_url)) =
        create_postgres_test_schema("postgres_reserve_next_job_id").await
    else {
        return;
    };

    let db = Database::open_target(DatabaseTarget::PostgresUrl(target_url)).unwrap();
    let handles = (0..16)
        .map(|_| {
            let db = db.clone();
            std::thread::spawn(move || db.reserve_next_job_id().unwrap().0)
        })
        .collect::<Vec<_>>();

    let mut ids = handles
        .into_iter()
        .map(|handle| handle.join().unwrap())
        .collect::<Vec<_>>();
    ids.sort_unstable();

    assert_eq!(ids, (10_000..10_016).collect::<Vec<_>>());
    assert_eq!(
        db.get_setting("next_job_id").unwrap(),
        Some("10016".to_string())
    );

    drop(db);
    execute_schema_ddl(&admin_pool, format!("DROP SCHEMA {schema} CASCADE")).await;
    admin_pool.close().await;
}

#[tokio::test]
async fn postgres_tags_follow_the_rules_when_configured() {
    let Some((admin_pool, schema, target_url)) = create_postgres_test_schema("postgres_tags").await
    else {
        return;
    };

    let db = Database::open_target(DatabaseTarget::PostgresUrl(target_url)).unwrap();
    crate::tags::tests::exercise_tags(&db);

    drop(db);
    execute_schema_ddl(&admin_pool, format!("DROP SCHEMA {schema} CASCADE")).await;
    admin_pool.close().await;
}

#[tokio::test]
async fn postgres_post_processing_roundtrip_when_configured() {
    let Some((admin_pool, schema, target_url)) =
        create_postgres_test_schema("postgres_post_processing").await
    else {
        return;
    };

    let mut db = Database::open_target(DatabaseTarget::PostgresUrl(target_url)).unwrap();
    db.set_encryption_key(crate::persistence::encryption::EncryptionKey::generate());

    let settings = crate::post_processing::model::PostProcessingSettings {
        execution_enabled: true,
        concurrency: 3,
        termination_grace_seconds: 20,
        ..Default::default()
    };
    db.save_post_processing_settings(&settings).unwrap();
    assert_eq!(db.post_processing_settings().unwrap(), settings);

    let script = crate::post_processing::model::ScriptName::new("notify.sh").unwrap();
    let token = db.create_secret("Notify token", "hunter2").unwrap();
    let instance = db
        .create_script_instance(
            crate::post_processing::instances::ScriptInstanceDraft::new(
                script.clone(),
                crate::post_processing::instances::InstanceTrigger::Queue(
                    crate::post_processing::model::QueueEvent::NzbAdded,
                ),
            )
            .named("Notify")
            .input("Server", "example.test")
            .secret_input("Token", &token.id)
            .sealed_input("Password", "hunter3")
            .category("movies")
            .fire_and_forget()
            .timeout(90),
        )
        .unwrap();
    assert_eq!(
        db.script_instances().unwrap(),
        std::slice::from_ref(&instance)
    );
    // A secret is never handed back with the instance.
    assert_eq!(
        instance
            .inputs
            .iter()
            .map(|input| (
                input.name.as_str(),
                input.value.as_str(),
                input.secret.as_ref().map(|secret| secret.name.as_str()),
                input.sealed
            ))
            .collect::<Vec<_>>(),
        [
            ("Server", "example.test", None, false),
            ("Token", "", Some("Notify token"), false),
            ("Password", "", None, true)
        ]
    );
    assert!(matches!(
        db.delete_secret(&token.id),
        Err(crate::post_processing::secrets::SecretError::InUse(_))
    ));
    let run_inputs = db
        .script_instance_run_inputs(&instance.id)
        .unwrap()
        .unwrap();
    assert_eq!(run_inputs.len(), 3);
    assert!(run_inputs[1].value().is_secret());
    assert!(matches!(
        run_inputs[2].value(),
        crate::post_processing::model::OptionValue::Secret(value)
            if value.expose_for_execution() == "hunter3"
    ));
    // Saved back as it was read, the instance keeps its own secret sealed.
    let kept = db
        .update_script_instance(
            &instance.id,
            crate::post_processing::instances::ScriptInstanceDraft::from_instance(&instance),
        )
        .unwrap();
    assert_eq!(kept.inputs, instance.inputs);
    assert!(matches!(
        db.script_instance_run_inputs(&instance.id).unwrap().unwrap()[2].value(),
        crate::post_processing::model::OptionValue::Secret(value)
            if value.expose_for_execution() == "hunter3"
    ));
    db.validate_encrypted_credentials(db.encryption_key().unwrap())
        .unwrap();
    let feed_instance = db
        .create_script_instance(crate::post_processing::instances::ScriptInstanceDraft::new(
            script.clone(),
            crate::post_processing::instances::InstanceTrigger::Feed,
        ))
        .unwrap();
    db.insert_rss_feed(&RssFeedRow {
        id: 7,
        name: "fixture".into(),
        url: "https://feed.invalid".into(),
        enabled: true,
        poll_interval_secs: 900,
        scripts: Vec::new(),
        username: None,
        password: None,
        default_category: None,
        default_metadata: Vec::new(),
        etag: None,
        last_modified: None,
        last_polled_at: None,
        last_success_at: None,
        last_error: None,
        last_fault: None,
        consecutive_failures: 0,
    })
    .unwrap();
    db.set_feed_script_instances(7, std::slice::from_ref(&feed_instance.id))
        .unwrap();
    assert_eq!(
        db.feed_script_instance_ids(7).unwrap(),
        std::slice::from_ref(&feed_instance.id)
    );
    db.reorder_script_instances(&[feed_instance.id.clone(), instance.id.clone()])
        .unwrap();
    assert_eq!(
        db.script_instances()
            .unwrap()
            .iter()
            .map(|saved| saved.id.clone())
            .collect::<Vec<_>>(),
        [feed_instance.id.clone(), instance.id.clone()]
    );
    assert!(db.delete_script_instance(&feed_instance.id).unwrap());
    assert!(db.feed_script_instance_ids(7).unwrap().is_empty());
    assert!(db.delete_script_instance(&instance.id).unwrap());
    assert!(db.script_instances().unwrap().is_empty());

    let job_id = 4242;
    db.insert_job_history(&crate::history::JobHistoryRow {
        output_share: None,
        failure: None,
        protocol: crate::jobs::Protocol::Nzb,
        job_id,
        job_hash: None,
        name: "postgres roundtrip".into(),
        status: HistoryStatus::Complete,
        failure_cause: None,
        error_message: None,
        total_bytes: 1,
        downloaded_bytes: 1,
        optional_recovery_bytes: 0,
        optional_recovery_downloaded_bytes: 0,
        failed_bytes: 0,
        health: 1_000,
        category: None,
        output_dir: None,
        nzb_path: None,
        created_at: 1,
        completed_at: 2,
        metadata: Default::default(),
        server_attribution: None,
        archived_at: None,
    })
    .unwrap();
    let results = vec![crate::post_processing::model::ScriptResult {
        script,
        instance_id: Some("instance".into()),
        instance_name: Some("Notify".into()),
        event: Default::default(),
        adapter: crate::post_processing::model::ScriptAdapter::Nzbget,
        status: crate::post_processing::model::ScriptStatus::Succeeded,
        exit_code: Some(93),
        duration_ms: 5,
        output_tail: "postgres-log".into(),
        output_id: None,
        background: false,
        output_truncated: true,
        error_message: None,
        finished_at_epoch_ms: 3,
        confinement: Default::default(),
    }];
    db.save_job_post_processing_results(
        job_id,
        crate::post_processing::model::PostProcessingSummary::Succeeded,
        &results,
    )
    .unwrap();
    let stored = db.job_post_processing_results(job_id).unwrap();
    assert_eq!(stored, results);

    drop(db);
    execute_schema_ddl(&admin_pool, format!("DROP SCHEMA {schema} CASCADE")).await;
    admin_pool.close().await;
}

// sqlx hands a dropped connection back to the pool from a spawned task. The
// sync writer used to run on a current-thread runtime that only ran that
// task inside its next job, so a write left its connection checked out
// until another write came, and a one-connection pool timed out on the
// read after it. Every connection now returns with no further job.
#[test]
fn a_sync_write_returns_its_connection_without_another_job() {
    let temp = tempfile::tempdir().unwrap();
    let db = Database::open(&temp.path().join("weaver.db")).unwrap();
    db.set_setting("returns", "1").unwrap();

    let DatabaseServices::Sqlite(services) = db.services() else {
        unreachable!("a path opens SQLite");
    };
    let pool = services.pool();
    while pool.num_idle() < pool.size() as usize {
        std::thread::yield_now();
    }
}

// A scratch database's storage facts are read without a write: its files
// measured where they are, its page layout and journal mode as SQLite
// reports them.
#[test]
fn sqlite_storage_facts_read_a_scratch_database() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("storage-facts.db");
    let db = Database::open(&path).unwrap();

    let sizes = db.sqlite_file_sizes().expect("a SQLite database has files");
    let main_len = std::fs::metadata(&path).unwrap().len();
    assert!(
        matches!(sizes.database_file, SqliteFileSize::Present(len) if len == main_len),
        "{:?}",
        sizes.database_file
    );
    assert!(main_len > 0);
    for (name, file) in [("wal", &sizes.wal_file), ("shm", &sizes.shm_file)] {
        assert!(
            !matches!(file, SqliteFileSize::Unreadable(_)),
            "{name}: {file:?}"
        );
    }
    let facts = db.sqlite_page_facts().expect("a SQLite database has pages");
    let page_size = facts.page_size.unwrap();
    assert!(
        page_size.is_power_of_two() && page_size >= 512,
        "{page_size}"
    );
    let page_count = facts.page_count.unwrap();
    assert!(page_count > 0);
    assert!(facts.freelist_count.unwrap() <= page_count);
    assert_eq!(facts.journal_mode.unwrap(), "wal");
    db.close().unwrap();
}

// A torrent's job's history row and an NZB job's archive go through the one
// owner of the archives the database has no room for: refused for want of
// room, each is kept, in the order they came, and the listener is told of
// each the same way; one pass writes both, in that order, and says so of
// each. The torrent's waiter hears it was kept, then that it was written.
#[tokio::test]
async fn a_torrent_history_row_is_kept_and_written_as_an_nzb_archive_is() {
    use super::ArchiveNews::{Kept, LetGo};
    let no_room = || crate::StateError::OutOfSpace(NoRoom::Full);
    let refuse = |error| super::ARCHIVE_REFUSED.lock().unwrap().push_back(error);
    let db = Database::open_in_memory().unwrap();
    let news = Arc::new(Mutex::new(Vec::new()));
    db.hear_archive_news({
        let news = Arc::clone(&news);
        move |said| news.lock().unwrap().push(said)
    });
    let told = || std::mem::take(&mut *news.lock().unwrap());
    let nzb = weaver_server_base::jobs::ids::JobId(811);
    let torrent = weaver_server_base::jobs::ids::JobId(812);
    db.create_active_job(&postgres_sample_job(nzb)).unwrap();
    refuse(no_room());
    let mut nzb_written = db
        .try_queue_archive_job_with_terminal_cause(nzb, postgres_sample_history(nzb), None)
        .unwrap();
    refuse(no_room());
    let mut row = postgres_sample_history(torrent);
    row.protocol = crate::jobs::Protocol::Torrent;
    let status = crate::jobs::model::CopiedHistoryStatus::from(row.status);
    let (mut torrent_written, torrent_kept) = db
        .queue_torrent_history(torrent, row, status, true, Vec::new(), None)
        .unwrap();
    torrent_kept.await.expect("the torrent's row is kept");
    db.flush_write_queue().await.unwrap();
    assert_eq!(db.kept_archive_jobs(), [nzb, torrent]);
    assert_eq!(told(), [Kept(nzb), Kept(torrent)]);
    assert!(nzb_written.try_recv().is_err(), "nothing written");
    assert!(torrent_written.try_recv().is_err(), "nothing written");

    db.retry_kept_archives(0);
    db.flush_write_queue().await.unwrap();
    assert!(db.kept_archive_jobs().is_empty());
    let let_go = |job_id| LetGo {
        job_id,
        written: true,
    };
    assert_eq!(told(), [let_go(nzb), let_go(torrent)]);
    nzb_written.await.unwrap();
    torrent_written.await.unwrap();
    for job_id in [nzb, torrent] {
        assert_eq!(
            db.get_job_history(job_id.0).unwrap().unwrap().status,
            HistoryStatus::Complete
        );
    }
}

// A newer history row for a torrent's job takes the place of the one kept
// for it: the kept one is let go unwritten, its waiter told it is lost, and
// only the newer one is written, so room coming back never writes the older
// over it. An NZB job's archive kept beside it is untouched.
#[tokio::test]
async fn a_newer_torrent_history_row_lets_go_the_one_kept() {
    use super::ArchiveNews::{Kept, LetGo};
    let no_room = || crate::StateError::OutOfSpace(NoRoom::Full);
    let refuse = |error| super::ARCHIVE_REFUSED.lock().unwrap().push_back(error);
    let db = Database::open_in_memory().unwrap();
    let news = Arc::new(Mutex::new(Vec::new()));
    db.hear_archive_news({
        let news = Arc::clone(&news);
        move |said| news.lock().unwrap().push(said)
    });
    let told = || std::mem::take(&mut *news.lock().unwrap());
    let nzb = weaver_server_base::jobs::ids::JobId(821);
    let torrent = weaver_server_base::jobs::ids::JobId(822);
    db.create_active_job(&postgres_sample_job(nzb)).unwrap();
    refuse(no_room());
    let _nzb_written = db
        .try_queue_archive_job_with_terminal_cause(nzb, postgres_sample_history(nzb), None)
        .unwrap();
    let mut first = postgres_sample_history(torrent);
    first.protocol = crate::jobs::Protocol::Torrent;
    first.status = HistoryStatus::Partial;
    refuse(no_room());
    let (older, _) = db
        .queue_torrent_history(
            torrent,
            first.clone(),
            HistoryStatus::Partial.into(),
            false,
            Vec::new(),
            None,
        )
        .unwrap();
    db.flush_write_queue().await.unwrap();
    assert_eq!(told(), [Kept(nzb), Kept(torrent)]);

    let mut newer = first;
    newer.status = HistoryStatus::Cancelled;
    let (written, _) = db
        .queue_torrent_history(
            torrent,
            newer,
            HistoryStatus::Cancelled.into(),
            true,
            Vec::new(),
            None,
        )
        .unwrap();
    written.await.unwrap();
    assert!(older.await.is_err(), "the older row is lost");
    assert_eq!(
        told(),
        [LetGo {
            job_id: torrent,
            written: false
        }]
    );
    assert_eq!(db.kept_archive_jobs(), [nzb]);
    assert_eq!(
        db.get_job_history(torrent.0).unwrap().unwrap().status,
        HistoryStatus::Cancelled
    );
}

// Start-up sets the instance key after the writer took its own handle; a
// queued write still runs with it.
#[tokio::test]
async fn a_key_set_after_open_reaches_queued_writes() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = Database::open(&dir.path().join("weaver.db")).unwrap();
    assert!(db.encryption_key().is_none());
    db.set_encryption_key(crate::persistence::encryption::EncryptionKey::generate());
    let committed = db
        .try_queue_job_write_committed(
            weaver_server_base::jobs::ids::JobId(1),
            WriteLabel::Test,
            |db| match db.encryption_key() {
                Some(_) => Ok(()),
                None => Err(StateError::Database(StoreFault::injected(
                    "no key on the writer",
                ))),
            },
        )
        .unwrap();
    committed.await.unwrap().unwrap();
}
