// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// `database.json`: how a SQLite database is stored, the sizes of its files,
// how its pages are laid out and how large each table is, as bounds read
// without counting a row (see `diagnostic_tables`). The package is asked for when the database
// may be stalled, so the two halves are read apart: the file sizes need no
// database and are always written; the page facts wait on the read executor,
// and only for a short while. A value that cannot be read is `null`, named
// with a reason code in the file's `errors`, and an error entry in the
// manifest; the package never fails for it. Another engine has no such
// facts, and the file is left out.

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;
use weaver_server_core::jobs::diagnostic_tables::JobsDiagnosticTablesQueries;

use serde::Serialize;

use weaver_server_core::Database;
use weaver_server_core::closed_words::{closed_words, serialize_as_word};
use weaver_server_core::jobs::diagnostic_tables::DiagnosticTableSize;
use weaver_server_core::persistence::connection::{
    PragmaUnread, SqliteFileSize, SqliteFileSizes, SqlitePageFacts,
};
use weaver_server_core::persistence::sql_runtime::SqlEngine;

use super::archive::Component;
use super::bounded::{self, ComponentReason};

pub(super) const FILE: &str = "database.json";

closed_words! {
    // The values the file reports, as its errors name them.
    DatabaseValue {
        DatabaseBytes => "database_bytes",
        WalBytes => "wal_bytes",
        ShmBytes => "shm_bytes",
        PageSize => "page_size",
        PageCount => "page_count",
        FreelistCount => "freelist_count",
        JournalMode => "journal_mode",
        Tables => "tables",
    }
}

closed_words! {
    // Whether a database file is there. SQLite keeps no `-wal` or `-shm`
    // while none is open.
    FileState {
        Present => "present",
        Absent => "absent",
        Unreadable => "unreadable",
    }
}

closed_words! {
    // Every journal mode SQLite reports.
    JournalMode {
        Delete => "delete",
        Truncate => "truncate",
        Persist => "persist",
        Memory => "memory",
        Wal => "wal",
        Off => "off",
    }
}

serialize_as_word!(DatabaseValue);
serialize_as_word!(FileState);

pub(super) async fn collect_database_facts(db: &Database) -> Vec<Component> {
    let sizes = {
        let db = db.clone();
        tokio::task::spawn_blocking(move || db.sqlite_file_sizes()).await
    };
    let sizes = match sizes {
        Ok(Some(sizes)) => sizes,
        Ok(None) => return Vec::new(),
        Err(error) => {
            return vec![Component::failed(
                FILE,
                format!("the database file sizes could not be read: {error}"),
            )];
        }
    };
    let page_db = db.clone();
    let page_facts = bounded::blocking(move || Ok(page_db.sqlite_page_facts()));
    let table_db = db.clone();
    let table_sizes = bounded::blocking(move || {
        table_db
            .diagnostic_table_sizes()
            .transpose()
            .map_err(Arc::new)
    });
    collect_within(sizes, page_facts, table_sizes, bounded::DATABASE_WAIT).await
}

// Both reads wait until one deadline, side by side.
pub(super) async fn collect_within(
    sizes: SqliteFileSizes,
    page_facts: impl Future<Output = Result<Option<SqlitePageFacts>, bounded::ReadFault>>,
    table_sizes: impl Future<Output = Result<Option<Vec<DiagnosticTableSize>>, bounded::ReadFault>>,
    wait: Duration,
) -> Vec<Component> {
    let deadline = tokio::time::Instant::now() + wait;
    let (pages, tables) = tokio::join!(
        bounded::within(deadline, page_facts),
        bounded::within(deadline, table_sizes)
    );
    let tables = match tables {
        Ok(Some(tables)) => TableOutcome::Read(tables),
        Ok(None) => TableOutcome::Failed(NotRead::NotSqlite),
        Err(bounded::ReadRefused::TimedOut) => TableOutcome::TimedOut(wait),
        Err(bounded::ReadRefused::Failed(fault)) => TableOutcome::Failed(NotRead::Read(fault)),
    };
    let pages = match pages {
        Ok(Some(facts)) => PageOutcome::Read(facts),
        // The engine was SQLite a moment ago; a page read that now finds
        // another has nothing to report.
        Ok(None) => PageOutcome::Failed(NotRead::NotSqlite),
        Err(bounded::ReadRefused::TimedOut) => PageOutcome::TimedOut(wait),
        Err(bounded::ReadRefused::Failed(fault)) => PageOutcome::Failed(NotRead::Read(fault)),
    };
    database_components(&sizes, &pages, &tables)
}

// Why the database's own facts were not read.
#[derive(Debug)]
pub(super) enum NotRead {
    NotSqlite,
    Read(bounded::ReadFault),
}

impl std::fmt::Display for NotRead {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotSqlite => f.write_str("the database engine is not SQLite"),
            Self::Read(fault) => write!(f, "{fault}"),
        }
    }
}

pub(super) enum PageOutcome {
    Read(SqlitePageFacts),
    Failed(NotRead),
    TimedOut(Duration),
}

pub(super) enum TableOutcome {
    Read(Vec<DiagnosticTableSize>),
    Failed(NotRead),
    TimedOut(Duration),
}

#[derive(Serialize)]
struct DatabaseFacts<'a> {
    engine: SqlEngine,
    files: DatabaseFiles,
    page_size: Option<u64>,
    page_count: Option<u64>,
    freelist_count: Option<u64>,
    journal_mode: Option<&'a str>,
    // Each table by name, with its size as bounds; `null` when they could
    // not be read.
    tables: Option<Vec<TableSize<'a>>>,
    // The values that could not be read, each by name, with why.
    errors: Vec<ValueError>,
}

#[derive(Serialize)]
struct DatabaseFiles {
    database: FileSize,
    wal: FileSize,
    shm: FileSize,
}

#[derive(Serialize)]
struct FileSize {
    state: FileState,
    bytes: Option<u64>,
}

// The field names say how exact each figure is: an upper bound read from the
// largest rowid, and the count `ANALYZE` stored when it last ran.
#[derive(Serialize)]
struct TableSize<'a> {
    table: &'a str,
    rows_upper_bound: Option<u64>,
    rows_estimated_at_last_analyze: Option<u64>,
}

#[derive(Serialize)]
struct ValueError {
    value: DatabaseValue,
    reason: ComponentReason,
    error: String,
}

const PAGE_VALUES: [DatabaseValue; 4] = [
    DatabaseValue::PageSize,
    DatabaseValue::PageCount,
    DatabaseValue::FreelistCount,
    DatabaseValue::JournalMode,
];

// The file and its manifest entries. Each also carries its name-free form,
// which ships when the stand-in table cannot be built: the same numbers,
// codes and reasons, with every error sentence, which may hold OS or
// database text and so a path, replaced by a fixed one for its reason.
pub(super) fn database_components(
    sizes: &SqliteFileSizes,
    pages: &PageOutcome,
    tables: &TableOutcome,
) -> Vec<Component> {
    let as_read = components_with(sizes, pages, tables, Sentences::AsRead);
    let fixed = components_with(sizes, pages, tables, Sentences::Fixed);
    as_read
        .into_iter()
        .zip(fixed)
        .map(|(as_read, fixed)| as_read.names_nothing_as(fixed.outcome))
        .collect()
}

#[derive(Clone, Copy)]
enum Sentences {
    // The error text as the OS or the database gave it.
    AsRead,
    // One fixed sentence per reason code.
    Fixed,
}

fn fixed_sentence(reason: ComponentReason) -> &'static str {
    match reason {
        ComponentReason::TimedOut => "the database did not answer in time",
        ComponentReason::Unreadable => "the file's size could not be read",
        ComponentReason::ReadFailed | ComponentReason::PipelineStopped => {
            "the value could not be read"
        }
    }
}

fn components_with<'a>(
    sizes: &SqliteFileSizes,
    pages: &'a PageOutcome,
    tables: &'a TableOutcome,
    sentences: Sentences,
) -> Vec<Component> {
    let mut errors = Vec::new();
    let files = DatabaseFiles {
        database: file_size(
            &mut errors,
            DatabaseValue::DatabaseBytes,
            &sizes.database_file,
        ),
        wal: file_size(&mut errors, DatabaseValue::WalBytes, &sizes.wal_file),
        shm: file_size(&mut errors, DatabaseValue::ShmBytes, &sizes.shm_file),
    };
    let (page_size, page_count, freelist_count, journal_mode) = match pages {
        PageOutcome::Read(facts) => (
            value_or_error(&mut errors, DatabaseValue::PageSize, &facts.page_size).copied(),
            value_or_error(&mut errors, DatabaseValue::PageCount, &facts.page_count).copied(),
            value_or_error(
                &mut errors,
                DatabaseValue::FreelistCount,
                &facts.freelist_count,
            )
            .copied(),
            value_or_error(&mut errors, DatabaseValue::JournalMode, &facts.journal_mode)
                .map(String::as_str),
        ),
        PageOutcome::Failed(error) => {
            for value in PAGE_VALUES {
                errors.push(ValueError {
                    value,
                    reason: ComponentReason::ReadFailed,
                    error: error.to_string(),
                });
            }
            (None, None, None, None)
        }
        PageOutcome::TimedOut(wait) => {
            for value in PAGE_VALUES {
                errors.push(ValueError {
                    value,
                    reason: ComponentReason::TimedOut,
                    error: format!("the database did not answer within {}ms", wait.as_millis()),
                });
            }
            (None, None, None, None)
        }
    };
    let tables = match tables {
        TableOutcome::Read(tables) => Some(
            tables
                .iter()
                .map(|size| TableSize {
                    table: &size.table,
                    rows_upper_bound: size.rows_upper_bound,
                    rows_estimated_at_last_analyze: size.rows_estimated_at_last_analyze,
                })
                .collect(),
        ),
        TableOutcome::Failed(error) => {
            errors.push(ValueError {
                value: DatabaseValue::Tables,
                reason: ComponentReason::ReadFailed,
                error: error.to_string(),
            });
            None
        }
        TableOutcome::TimedOut(wait) => {
            errors.push(ValueError {
                value: DatabaseValue::Tables,
                reason: ComponentReason::TimedOut,
                error: format!("the database did not answer within {}ms", wait.as_millis()),
            });
            None
        }
    };
    // Both forms carry the same manifest entries, one per value read as
    // missing, so each entry has its name-free twin.
    let manifest_entries = errors.len();
    // The journal mode is text the database returns; without the table only
    // one of SQLite's own modes is let through. One that is not is named in
    // the file's errors only.
    let journal_mode = match (sentences, journal_mode) {
        (Sentences::Fixed, Some(mode)) => match JournalMode::parse(mode) {
            Some(known) => Some(known.as_str()),
            None => {
                errors.push(ValueError {
                    value: DatabaseValue::JournalMode,
                    reason: ComponentReason::ReadFailed,
                    error: String::new(),
                });
                None
            }
        },
        (_, mode) => mode,
    };
    if let Sentences::Fixed = sentences {
        for error in &mut errors {
            error.error = fixed_sentence(error.reason).to_string();
        }
    }

    let mut components: Vec<Component> = errors[..manifest_entries]
        .iter()
        .map(|failed| {
            Component::failed_because(
                FILE,
                failed.reason,
                format!("{} could not be read: {}", failed.value, failed.error),
            )
        })
        .collect();
    components.push(Component::json(
        FILE,
        &DatabaseFacts {
            engine: SqlEngine::Sqlite,
            files,
            page_size,
            page_count,
            freelist_count,
            journal_mode,
            tables,
            errors,
        },
    ));
    components
}

fn file_size(
    errors: &mut Vec<ValueError>,
    value: DatabaseValue,
    size: &SqliteFileSize,
) -> FileSize {
    match size {
        SqliteFileSize::Present(bytes) => FileSize {
            state: FileState::Present,
            bytes: Some(*bytes),
        },
        SqliteFileSize::Absent => FileSize {
            state: FileState::Absent,
            bytes: None,
        },
        SqliteFileSize::Unreadable(error) => {
            errors.push(ValueError {
                value,
                reason: ComponentReason::Unreadable,
                error: error.to_string(),
            });
            FileSize {
                state: FileState::Unreadable,
                bytes: None,
            }
        }
    }
}

fn value_or_error<'a, T>(
    errors: &mut Vec<ValueError>,
    value: DatabaseValue,
    read: &'a Result<T, PragmaUnread>,
) -> Option<&'a T> {
    match read {
        Ok(read) => Some(read),
        Err(error) => {
            errors.push(ValueError {
                value,
                reason: ComponentReason::ReadFailed,
                error: error.to_string(),
            });
            None
        }
    }
}
