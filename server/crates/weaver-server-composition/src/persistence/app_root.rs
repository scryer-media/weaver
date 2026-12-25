// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Saved paths follow the app's own folder when the system moves it. iOS gives
// an app a new container path on every install and update, while the database
// keeps the absolute paths it was given. The root those paths were written
// under is a setting; a start under another root moves every saved path below
// the old one, then records the new one.

use std::ffi::OsString;
use std::time::Instant;

use weaver_server_disk::store::Location;
use weaver_server_jobs::jobs::attributes::EXISTING_DIR_ATTRIBUTE_KEY;
use weaver_server_jobs::jobs::working_dir::{
    OutputMarkerMove, WorkingMarkersMoved, move_output_marker, move_working_markers,
};
use weaver_server_settings::settings::archive_passwords::PASSWORD_FILE;
use weaver_server_settings::settings::keys::{
    APP_ROOT_KEY, BACKUP_STORAGE_KEY, COMPLETE_DIR_KEY, DATA_DIR_KEY, INTERMEDIATE_DIR_KEY,
    LEGACY_INTERMEDIATE_DIR_KEY, PENDING_DOWNLOAD_ROOT_KEY, SCRIPT_DIRECTORY_KEY,
    TORRENT_INCOMPLETE_DIR_KEY, TORRENT_SESSION_DIR_KEY, WATCH_FOLDER_PATH_KEY,
};

use super::sql_runtime::{SqlArg, SqlRuntime, StoreDatastore};
use super::{Database, StateError};
use crate::settings::persistence::SettingsPersistenceQueries;
use crate::settings::queries::SettingsQueries;

#[cfg(test)]
mod tests;

// How many rows one batch of a growing table takes in. A batch ends at a whole
// owner, so an owner with more rows than this is one batch of its own.
const ROWS_PER_BATCH: i64 = 1_000;

// A table that holds absolute paths.
#[derive(Debug, Clone, Copy)]
struct PathTable {
    table: &'static str,
    columns: &'static [&'static str],
    rows: PathRows,
    walk: Walk,
}

// Which of a table's rows hold a path in those columns.
#[derive(Debug, Clone, Copy)]
enum PathRows {
    Every,
    // The rows whose key column has one of these values.
    Keyed {
        column: &'static str,
        keys: &'static [&'static str],
    },
}

// How a table is walked.
#[derive(Debug, Clone, Copy)]
enum Walk {
    // Few rows by nature: one statement.
    Whole,
    // Grows with use: one statement per range of this integer column, the
    // first of the table's primary key.
    ByOwner(&'static str),
    // As `ByOwner`, where the path is the rest of the primary key: a row whose
    // new path the owner already has stays as it is, since moving it would
    // name one file twice.
    ByOwnerUniquePath(&'static str),
}

const EXISTING_DIR_ROWS: PathRows = PathRows::Keyed {
    column: "key",
    keys: &[EXISTING_DIR_ATTRIBUTE_KEY],
};

// Every column that holds an absolute path, and the settings that do. A path
// inside a blob or a JSON value is not here and does not move.
const PATH_TABLES: &[PathTable] = &[
    PathTable {
        table: "settings",
        columns: &["value"],
        rows: PathRows::Keyed {
            column: "key",
            keys: &[
                DATA_DIR_KEY,
                INTERMEDIATE_DIR_KEY,
                LEGACY_INTERMEDIATE_DIR_KEY,
                COMPLETE_DIR_KEY,
                WATCH_FOLDER_PATH_KEY,
                TORRENT_SESSION_DIR_KEY,
                TORRENT_INCOMPLETE_DIR_KEY,
                SCRIPT_DIRECTORY_KEY,
                BACKUP_STORAGE_KEY,
                PASSWORD_FILE,
                PENDING_DOWNLOAD_ROOT_KEY,
            ],
        },
        walk: Walk::Whole,
    },
    PathTable {
        table: "categories",
        columns: &["dest_dir", "incomplete_dir"],
        rows: PathRows::Every,
        walk: Walk::Whole,
    },
    PathTable {
        table: "servers",
        columns: &["tls_ca_cert"],
        rows: PathRows::Every,
        walk: Walk::Whole,
    },
    PathTable {
        table: "script_confinement_paths",
        columns: &["path"],
        rows: PathRows::Every,
        walk: Walk::Whole,
    },
    // A source is a file's path or a web address; no address is under a root.
    PathTable {
        table: "i2p_bootstrap_source",
        columns: &["location"],
        rows: PathRows::Every,
        walk: Walk::Whole,
    },
    PathTable {
        table: "active_jobs",
        columns: &["nzb_path", "output_dir", "staging_dir"],
        rows: PathRows::Every,
        walk: Walk::ByOwner("job_id"),
    },
    PathTable {
        table: "active_extracted",
        columns: &["output_path"],
        rows: PathRows::Every,
        walk: Walk::ByOwner("job_id"),
    },
    PathTable {
        table: "job_attributes",
        columns: &["value"],
        rows: EXISTING_DIR_ROWS,
        walk: Walk::ByOwner("job_id"),
    },
    PathTable {
        table: "job_history",
        columns: &["output_dir", "nzb_path", "completed_files_root"],
        rows: PathRows::Every,
        walk: Walk::ByOwner("job_id"),
    },
    PathTable {
        table: "job_history_attributes",
        columns: &["value"],
        rows: EXISTING_DIR_ROWS,
        walk: Walk::ByOwner("job_id"),
    },
    PathTable {
        table: "job_history_files",
        columns: &["path"],
        rows: PathRows::Every,
        walk: Walk::ByOwnerUniquePath("job_id"),
    },
    PathTable {
        table: "torrents",
        columns: &["storage_dir", "save_path", "files_dir", "move_to"],
        rows: PathRows::Every,
        walk: Walk::ByOwner("job_id"),
    },
    PathTable {
        table: "torrent_held_paths",
        columns: &["path"],
        rows: PathRows::Every,
        walk: Walk::ByOwnerUniquePath("job_id"),
    },
    PathTable {
        table: "upload_jobs",
        columns: &["base_dir", "staging_dir", "nzb_path"],
        rows: PathRows::Every,
        walk: Walk::ByOwner("id"),
    },
    PathTable {
        table: "upload_torrents",
        columns: &["source_path", "torrent_path"],
        rows: PathRows::Every,
        walk: Walk::ByOwner("job_id"),
    },
];

// The columns that name a folder Weaver marks as one it delivered into. Such
// a marker is bound to the folder's path, and is made again for the new one.
struct MarkedFolders {
    table: &'static str,
    // The table's integer primary key.
    owner: &'static str,
    column: &'static str,
}

const MARKED_FOLDERS: &[MarkedFolders] = &[
    MarkedFolders {
        table: "job_history",
        owner: "job_id",
        column: "output_dir",
    },
    MarkedFolders {
        table: "active_jobs",
        owner: "job_id",
        column: "output_dir",
    },
    // The folder made for the torrent.
    MarkedFolders {
        table: "torrents",
        owner: "job_id",
        column: "storage_dir",
    },
    // A cross-seed's folder.
    MarkedFolders {
        table: "torrents",
        owner: "job_id",
        column: "files_dir",
    },
    // The folder a torrent downloads in until it is complete.
    MarkedFolders {
        table: "torrents",
        owner: "job_id",
        column: "save_path",
    },
];

#[derive(Debug, thiserror::Error)]
pub enum AppRootError {
    #[error("the app's root is not valid UTF-8")]
    NotUtf8,
    #[error("the app's root is not an absolute path below the filesystem root")]
    NotAbsolute,
    // Paths already moved could not be told from paths still to move.
    #[error("the app's root and the root the saved paths are under lie one inside the other")]
    Nested,
    #[error("the saved paths could not be moved to the app's root: {0}")]
    Store(#[from] StateError),
}

// The folder the system keeps this app's files in: absolute, with no `/` at
// its end.
#[derive(Clone, PartialEq, Eq)]
pub struct AppRoot(String);

impl AppRoot {
    pub fn parse(root: OsString) -> Result<Self, AppRootError> {
        let mut root = root.into_string().map_err(|_| AppRootError::NotUtf8)?;
        root.truncate(root.trim_end_matches('/').len());
        // The filesystem root itself is empty here.
        if !root.starts_with('/') {
            return Err(AppRootError::NotAbsolute);
        }
        Ok(Self(root))
    }

    // What every path under this root starts with.
    fn prefix(&self) -> String {
        format!("{}/", self.0)
    }

    fn holds(&self, other: &Self) -> bool {
        other.0.starts_with(&self.prefix())
    }

    // Where `path`, this root or a path under it, was under `old`.
    fn path_under(&self, old: &Self, path: &str) -> Option<String> {
        let rest = path.strip_prefix(self.0.as_str())?;
        (rest.is_empty() || rest.starts_with('/')).then(|| format!("{}{rest}", old.0))
    }

    // SQL that says whether `column` is this root or under it. The path is
    // compared as stored: a pattern would read a `%` or `_` in it.
    fn is_above(&self, column: &str, args: &mut Vec<SqlArg>) -> String {
        args.extend([
            SqlArg::Text(self.0.clone()),
            SqlArg::Text(self.prefix()),
            SqlArg::Text(self.prefix()),
        ]);
        format!("({column} = {{}} OR substr({column}, 1, length({{}})) = {{}})")
    }
}

// What following the root did.
#[derive(Debug, PartialEq, Eq)]
pub enum AppRootOutcome {
    // No root was stored: this one is now, and no path changed.
    Recorded,
    // The stored root is this one.
    Unchanged,
    // The rows changed per table, for the tables with any.
    Moved(Vec<TableMoved>),
}

#[derive(Debug, PartialEq, Eq)]
pub struct TableMoved {
    pub table: &'static str,
    pub rows: u64,
}

impl Database {
    // Brings every saved path under `root`, from the root they were saved
    // under. Call it before any saved path is read. The root is stored last,
    // so an interrupted run goes on at the next call: a row already moved is
    // no longer under the old root, and a marker already made again is valid.
    // It reads and writes folders on the calling thread, which may block.
    pub fn follow_app_root(&self, root: &AppRoot) -> Result<AppRootOutcome, AppRootError> {
        self.follow_app_root_in(root, ROWS_PER_BATCH)
    }

    fn follow_app_root_in(
        &self,
        root: &AppRoot,
        rows_per_batch: i64,
    ) -> Result<AppRootOutcome, AppRootError> {
        let Some(stored) = self.get_setting(APP_ROOT_KEY)? else {
            self.set_setting(APP_ROOT_KEY, &root.0)?;
            return Ok(AppRootOutcome::Recorded);
        };
        let old = AppRoot(stored);
        if old == *root {
            return Ok(AppRootOutcome::Unchanged);
        }
        if old.holds(root) || root.holds(&old) {
            return Err(AppRootError::Nested);
        }

        let started = Instant::now();
        tracing::info!(
            tables = ?PATH_TABLES.iter().map(|table| table.table).collect::<Vec<_>>(),
            "the app's folder moved: moving the saved paths with it"
        );
        let mut moved = Vec::new();
        for table in PATH_TABLES {
            let datastore = self.datastore();
            let roots = Roots {
                old: old.clone(),
                new: root.clone(),
            };
            let rows = self.run_sql_blocking(async move {
                move_table(&datastore, table, &roots, rows_per_batch).await
            })?;
            if rows > 0 {
                moved.push(TableMoved {
                    table: table.table,
                    rows,
                });
            }
        }
        let working = self.move_working_root_markers(&old, root)?;
        let outputs = self.move_output_folder_markers(&old, root, rows_per_batch)?;
        self.set_setting(APP_ROOT_KEY, &root.0)?;
        tracing::info!(
            rows = ?moved,
            working_markers = ?working.markers,
            unreadable_working_roots = working.unreadable_roots,
            output_markers = ?outputs,
            elapsed_ms = started.elapsed().as_millis() as u64,
            "moved the saved paths to the app's folder"
        );
        Ok(AppRootOutcome::Moved(moved))
    }

    // The markers of the working directories, all direct children of the
    // intermediate folder: a usenet job's, and a torrent's unpacking.
    fn move_working_root_markers(
        &self,
        old: &AppRoot,
        root: &AppRoot,
    ) -> Result<WorkingRootMoved, AppRootError> {
        let mut moved = WorkingRootMoved::default();
        if let Some(intermediate) = self.saved_intermediate_dir()?
            && let Some(before) = root.path_under(old, &intermediate)
        {
            match move_working_markers(
                &Location::from_text(&intermediate),
                &Location::from_text(&before),
            ) {
                Ok(markers) => moved.markers = markers,
                Err(_) => moved.unreadable_roots += 1,
            }
        }
        Ok(moved)
    }

    // The intermediate folder as the configuration resolves it: its setting,
    // else what that was called before, else its place in the data folder.
    fn saved_intermediate_dir(&self) -> Result<Option<String>, StateError> {
        for key in [INTERMEDIATE_DIR_KEY, LEGACY_INTERMEDIATE_DIR_KEY] {
            if let Some(dir) = self.get_setting(key)? {
                return Ok(Some(dir));
            }
        }
        Ok(self
            .get_setting(DATA_DIR_KEY)?
            .map(|data| format!("{data}/intermediate")))
    }

    // The markers of the saved folders under the new root, a page of rows at
    // a time: the page is read, then its folders are visited.
    fn move_output_folder_markers(
        &self,
        old: &AppRoot,
        root: &AppRoot,
        rows_per_page: i64,
    ) -> Result<OutputMarkersMoved, AppRootError> {
        let mut moved = OutputMarkersMoved::default();
        for folders in MARKED_FOLDERS {
            let mut after = i64::MIN;
            loop {
                let datastore = self.datastore();
                let under = root.clone();
                let page = self.run_sql_blocking(async move {
                    marked_folder_page(&datastore, folders, &under, after, rows_per_page).await
                })?;
                let Some((last, _)) = page.last() else {
                    break;
                };
                after = *last;
                for (_, dir) in &page {
                    let Some(before) = root.path_under(old, dir) else {
                        continue;
                    };
                    moved.count(
                        move_output_marker(
                            &Location::from_text(dir),
                            &Location::from_text(&before),
                        )
                        .ok(),
                    );
                }
            }
        }
        Ok(moved)
    }
}

// What became of the working directories' markers.
#[derive(Default)]
struct WorkingRootMoved {
    markers: WorkingMarkersMoved,
    unreadable_roots: u64,
}

// What became of the delivered folders' markers, per saved row that names a
// folder.
#[derive(Debug, Default)]
struct OutputMarkersMoved {
    rewritten: u64,
    current: u64,
    left: u64,
    unmarked: u64,
    failed: u64,
}

impl OutputMarkersMoved {
    fn count(&mut self, moved: Option<OutputMarkerMove>) {
        let count = match moved {
            Some(OutputMarkerMove::Rewritten) => &mut self.rewritten,
            Some(OutputMarkerMove::Current) => &mut self.current,
            Some(OutputMarkerMove::Left) => &mut self.left,
            Some(OutputMarkerMove::NothingToDo) => &mut self.unmarked,
            None => &mut self.failed,
        };
        *count += 1;
    }
}

// The next page of folders under `root` that `folders` names, each with its
// row's owner, in owner order.
async fn marked_folder_page(
    datastore: &StoreDatastore,
    folders: &MarkedFolders,
    root: &AppRoot,
    after: i64,
    rows_per_page: i64,
) -> Result<Vec<(i64, String)>, StateError> {
    let MarkedFolders {
        table,
        owner,
        column,
    } = folders;
    let mut args = vec![SqlArg::I64(after)];
    let under = root.is_above(column, &mut args);
    args.push(SqlArg::I64(rows_per_page));
    SqlRuntime::fetch_all(
        datastore.read_exec(),
        &format!(
            "SELECT {owner} AS owner, {column} AS dir FROM {table} \
             WHERE {owner} > {{}} AND {under} ORDER BY {owner} LIMIT {{}}"
        ),
        &args,
    )
    .await?
    .iter()
    .map(|row| Ok((row.i64("owner")?, row.text("dir")?)))
    .collect()
}

struct Roots {
    old: AppRoot,
    new: AppRoot,
}

impl Roots {
    // SQL for where a `column` under the old root is under the new one. The
    // remainder starts at the `/` after the old root, the prefix's last
    // character; the root itself has none.
    fn moved(&self, column: &str, args: &mut Vec<SqlArg>) -> String {
        args.extend([
            SqlArg::Text(self.new.0.clone()),
            SqlArg::Text(self.old.prefix()),
        ]);
        format!("{{}} || substr({column}, length({{}}))")
    }
}

// The condition that keeps to the rows holding a path, with its `AND`.
fn keyed(rows: PathRows, args: &mut Vec<SqlArg>) -> String {
    match rows {
        PathRows::Every => String::new(),
        PathRows::Keyed { column, keys } => {
            args.extend(keys.iter().map(|key| SqlArg::Text((*key).to_owned())));
            let among = vec!["{}"; keys.len()].join(", ");
            format!(" AND {column} IN ({among})")
        }
    }
}

// The statement that moves a table's paths, without a range.
fn move_statement(table: &PathTable, roots: &Roots) -> (String, Vec<SqlArg>) {
    let mut args = Vec::new();
    let mut set = Vec::with_capacity(table.columns.len());
    for column in table.columns {
        let under = roots.old.is_above(column, &mut args);
        let moved = roots.moved(column, &mut args);
        set.push(format!(
            "{column} = CASE WHEN {under} THEN {moved} ELSE {column} END"
        ));
    }
    let under = table
        .columns
        .iter()
        .map(|column| roots.old.is_above(column, &mut args))
        .collect::<Vec<_>>()
        .join(" OR ");
    let mut sql = format!(
        "UPDATE {} SET {} WHERE ({under})",
        table.table,
        set.join(", ")
    );
    sql.push_str(&keyed(table.rows, &mut args));
    match table.walk {
        Walk::Whole | Walk::ByOwner(_) => {}
        Walk::ByOwnerUniquePath(owner) => {
            let name = table.table;
            for column in table.columns {
                let moved = roots.moved(&format!("{name}.{column}"), &mut args);
                sql.push_str(&format!(
                    " AND NOT EXISTS (SELECT 1 FROM {name} AS kept \
                     WHERE kept.{owner} = {name}.{owner} AND kept.{column} = {moved})"
                ));
            }
        }
    }
    (sql, args)
}

async fn move_table(
    datastore: &StoreDatastore,
    table: &PathTable,
    roots: &Roots,
    rows_per_batch: i64,
) -> Result<u64, StateError> {
    let (sql, args) = move_statement(table, roots);
    let owner = match table.walk {
        Walk::Whole => return SqlRuntime::execute(datastore.write_exec(), &sql, &args).await,
        Walk::ByOwner(owner) | Walk::ByOwnerUniquePath(owner) => owner,
    };
    let sql = format!("{sql} AND {owner} > {{}} AND {owner} <= {{}}");
    let mut moved = 0;
    let mut after = i64::MIN;
    // Each statement is its own transaction.
    while let Some(last) = batch_end(datastore, table, owner, after, rows_per_batch).await? {
        let mut args = args.clone();
        args.extend([SqlArg::I64(after), SqlArg::I64(last)]);
        moved += SqlRuntime::execute(datastore.write_exec(), &sql, &args).await?;
        after = last;
    }
    Ok(moved)
}

// The last owner of the batch that follows `after`; none past the last row.
async fn batch_end(
    datastore: &StoreDatastore,
    table: &PathTable,
    owner: &str,
    after: i64,
    rows_per_batch: i64,
) -> Result<Option<i64>, StateError> {
    let mut args = vec![SqlArg::I64(after)];
    let keyed = keyed(table.rows, &mut args);
    args.push(SqlArg::I64(rows_per_batch));
    let row = SqlRuntime::fetch_optional(
        datastore.read_exec(),
        &format!(
            "SELECT MAX(owner) AS last_owner FROM (SELECT {owner} AS owner FROM {} \
             WHERE {owner} > {{}}{keyed} ORDER BY {owner} LIMIT {{}}) AS batch",
            table.table
        ),
        &args,
    )
    .await?;
    row.map_or(Ok(None), |row| row.opt_i64("last_owner"))
}
