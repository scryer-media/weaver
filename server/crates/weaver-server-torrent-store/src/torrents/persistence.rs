// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use weaver_server_db::persistence::{
    StateError,
    sql_runtime::{Commit, SqlArg, SqlEngine, SqlRuntime, SqlTx, max_rows_for_engine},
};
use weaver_server_settings::settings::model::tracker_host;

use super::file_index::FileRows;
use super::file_paths::{
    PathChange, PathRows, PathsWritten, TorrentFilePathsQueries, hold_paths_tx, leaving_tx,
    replace_tx,
};
use super::model::{
    FilePriority, KeptIntent, LinkKind, MAX_ADDED_WEB_SEED_URL_BYTES, MAX_ADDED_WEB_SEEDS,
    PendingWebSeed, TorrentCounters, TorrentInsert, TorrentIntent, TorrentRecord, TrackerEdit,
    TrackerEntry, UnpackEnd, file_priorities_str, named_by_str, on_i2p,
};
use super::pieces::Kept;
use super::queries::{
    TORRENT_COLUMNS, TorrentDatabase, TorrentsInternalQueries, count, counters_from_row,
    outputs_among, torrent_by_infohash_tx,
};
use super::relocate::Carried;
use super::saved_peers::{PeersDelta, PeersSaved};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use weaver_server_base::jobs::ids::JobId;
use weaver_server_settings::settings::SeedingPolicy;
use weaver_torrent::ResumePeers;

// A tracker row holds where the tracker sits in the announce list and who
// named it; how announcing to it goes is read from the session. Its URL is
// sealed, so its ciphertext differs each time it is written: the URL's keyed
// digest, `url_key`, is what says two rows of a tier are the same tracker,
// and the second is not kept.
const TRACKER_INSERT: &str =
    "INSERT INTO torrent_trackers (job_id, tier, url, url_key, named_by) VALUES ";
const TRACKER_ROW: &str = "({}, {}, {}, {}, {})";
const TRACKER_CONFLICT: &str = " ON CONFLICT (job_id, tier, url_key) DO NOTHING";
// Every host a torrent has announced to stays known after the torrent is
// gone, so a tracker rule can be picked from them. The URL is not kept: a
// private tracker's carries the operator's passkey.
const TRACKER_HOST_INSERT: &str = "INSERT INTO tracker_hosts (host) VALUES ";
const TRACKER_HOST_ROW: &str = "({})";
const TRACKER_HOST_CONFLICT: &str = " ON CONFLICT (host) DO NOTHING";

// A change of trackers and its sticky mark commit together. A tracker
// removed before the next restart cannot then put the torrent back on IP.
async fn mark_i2p_tx(
    tx: &mut SqlTx<'_>,
    ids: &[i64],
    observe: bool,
) -> Result<Option<i64>, StateError> {
    let mut changed = None;
    for chunk in ids.chunks(weaver_server_db::persistence::sql_runtime::max_rows_for_tx(
        tx, 1,
    )) {
        let placeholders = vec!["{}"; chunk.len()].join(", ");
        let args: Vec<_> = chunk.iter().copied().map(SqlArg::I64).collect();
        let sql = format!(
            "UPDATE torrents SET i2p = TRUE WHERE job_id IN ({placeholders}) AND i2p = FALSE"
        );
        if !observe || changed.is_some() {
            tx.execute(&sql, &args).await?;
        } else {
            let query = match tx {
                SqlTx::Postgres(_) => format!(
                    "WITH marked AS ({sql} RETURNING job_id) SELECT job_id FROM marked LIMIT 1"
                ),
                SqlTx::Sqlite(_) => format!("{sql} RETURNING job_id"),
            };
            changed = tx
                .fetch_optional(&query, &args)
                .await?
                .map(|row| row.i64("job_id"))
                .transpose()?;
        }
    }
    Ok(changed)
}

pub struct TrackerBatch {
    pub written: std::collections::HashSet<JobId>,
    // Only an actual transition returned by the write can prove the
    // transaction landed. A previously set mark proves nothing.
    pub changed: Option<i64>,
}

// A torrent's tracker rows (`insert_tracker_rows`).
pub async fn insert_trackers(
    tx: &mut SqlTx<'_>,
    job_id: i64,
    trackers: &[TrackerEntry],
    key: Option<&weaver_server_db::persistence::encryption::EncryptionKey>,
) -> Result<(), StateError> {
    let rows: Vec<(i64, &TrackerEntry)> =
        trackers.iter().map(|tracker| (job_id, tracker)).collect();
    insert_tracker_rows(tx, &rows, key).await
}

// The one place tracker rows are written, of one torrent or of many, each
// row its torrent's id and the tracker: each row, and the host of each,
// recorded as `tracker_host` spells it.
pub async fn insert_tracker_rows(
    tx: &mut SqlTx<'_>,
    rows: &[(i64, &TrackerEntry)],
    key: Option<&weaver_server_db::persistence::encryption::EncryptionKey>,
) -> Result<(), StateError> {
    // As many rows a statement as its binds allow.
    for chunk in rows.chunks(weaver_server_db::persistence::sql_runtime::max_rows_for_tx(
        tx, 5,
    )) {
        let sql = format!(
            "{TRACKER_INSERT}{}{TRACKER_CONFLICT}",
            vec![TRACKER_ROW; chunk.len()].join(", ")
        );
        let mut args = Vec::with_capacity(chunk.len() * 5);
        for &(job_id, tracker) in chunk {
            args.extend([
                SqlArg::I64(job_id),
                SqlArg::I64(i64::from(tracker.tier)),
                // Sealed: a private tracker's URL carries the passkey.
                SqlArg::Text(super::sealed::seal_url(key, &tracker.url)?),
                SqlArg::Bytes(super::sealed::url_key(key, &tracker.url)?),
                SqlArg::Text(named_by_str(tracker.named_by).to_owned()),
            ]);
        }
        tx.execute(&sql, &args).await?;
    }
    let hosts: Vec<String> = rows
        .iter()
        .filter_map(|(_, tracker)| tracker_host(&tracker.url))
        .collect::<std::collections::BTreeSet<String>>()
        .into_iter()
        .collect();
    for chunk in hosts.chunks(weaver_server_db::persistence::sql_runtime::max_rows_for_tx(
        tx, 1,
    )) {
        let sql = format!(
            "{TRACKER_HOST_INSERT}{}{TRACKER_HOST_CONFLICT}",
            vec![TRACKER_HOST_ROW; chunk.len()].join(", ")
        );
        let args: Vec<SqlArg> = chunk.iter().cloned().map(SqlArg::Text).collect();
        tx.execute(&sql, &args).await?;
    }
    Ok(())
}

// The web seeds the operator named for torrent `job_id`, as `urls`, in
// place of those it had: each by its URL's keyed digest, as a tracker's is.
pub async fn replace_operator_web_seeds(
    tx: &mut SqlTx<'_>,
    job_id: i64,
    urls: &[String],
    key: Option<&weaver_server_db::persistence::encryption::EncryptionKey>,
) -> Result<(), StateError> {
    tx.execute(
        "DELETE FROM torrent_operator_web_seeds WHERE job_id = {}",
        &[SqlArg::I64(job_id)],
    )
    .await?;
    for chunk in urls.chunks(weaver_server_db::persistence::sql_runtime::max_rows_for_tx(
        tx, 2,
    )) {
        let sql = format!(
            "INSERT INTO torrent_operator_web_seeds (job_id, url_key) VALUES {} \
             ON CONFLICT (job_id, url_key) DO NOTHING",
            vec!["({}, {})"; chunk.len()].join(", ")
        );
        let mut args = Vec::with_capacity(chunk.len() * 2);
        for url in chunk {
            args.extend([
                SqlArg::I64(job_id),
                SqlArg::Bytes(super::sealed::url_key(key, url)?),
            ]);
        }
        tx.execute(&sql, &args).await?;
    }
    Ok(())
}

// One column of each torrent `rows` names, each row its id and the value,
// as `UPDATE ... CASE` statements of as many rows as their binds allow.
// A torrent named twice takes the value named last, as one statement per
// row in turn left it.
pub async fn update_column_tx(
    tx: &mut SqlTx<'_>,
    column: &str,
    rows: &[(i64, SqlArg)],
) -> Result<(), StateError> {
    update_table_column_tx(tx, "torrents", column, rows).await
}

// [`update_column_tx`] on `table`, one of a torrent's tables keyed by its
// job.
pub async fn update_table_column_tx(
    tx: &mut SqlTx<'_>,
    table: &str,
    column: &str,
    rows: &[(i64, SqlArg)],
) -> Result<(), StateError> {
    let mut seen = std::collections::HashSet::with_capacity(rows.len());
    let mut last: Vec<&(i64, SqlArg)> = rows
        .iter()
        .rev()
        .filter(|(id, _)| seen.insert(*id))
        .collect();
    last.reverse();
    // Three binds a row: the CASE arm's id and value, and the id in the
    // list.
    for chunk in last.chunks(weaver_server_db::persistence::sql_runtime::max_rows_for_tx(
        tx, 3,
    )) {
        let sql = format!(
            "UPDATE {table} SET {column} = CASE job_id {}END WHERE job_id IN ({})",
            "WHEN {} THEN {} ".repeat(chunk.len()),
            vec!["{}"; chunk.len()].join(", ")
        );
        let mut args = Vec::with_capacity(chunk.len() * 3);
        for (id, value) in chunk {
            args.push(SqlArg::I64(*id));
            args.push(value.clone());
        }
        args.extend(chunk.iter().map(|(id, _)| SqlArg::I64(*id)));
        tx.execute(&sql, &args).await?;
    }
    Ok(())
}

// The mark a removal leaves on a torrent's row: its files kept, or asked
// to go with it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetiringMark {
    Kept,
    Deleted,
}

impl RetiringMark {
    pub const ALL: [Self; 2] = [Self::Kept, Self::Deleted];

    pub const fn of(delete_files: bool) -> Self {
        if delete_files {
            Self::Deleted
        } else {
            Self::Kept
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Kept => "kept",
            Self::Deleted => "deleted",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|mark| mark.as_str() == value)
    }
}

/// One torrent's `torrent_adopted` and `torrent_outputs`, as
/// [`TorrentsPersistenceInsertPlacedTorrentInternalQueries::torrents_made`] reads them for many.
pub type MadeRead = (
    Result<Option<super::model::Adopted>, StateError>,
    Result<Vec<String>, StateError>,
);

/// Seed mode as a pass over the torrents found it, written together by
/// [`TorrentsPersistenceInsertPlacedTorrentInternalQueries::write_torrent_seed_modes`].
#[derive(Debug, Default, PartialEq, Eq)]
pub struct TorrentSeedWrites {
    /// Left seed mode: no check passed in it is kept.
    pub left: Vec<JobId>,
    /// The pieces each still in it has checked, a bitfield as the wire's.
    pub verified: Vec<(JobId, Vec<u8>)>,
    /// Set to super-seed, and turned off by a check that ended short of a
    /// seed.
    pub super_seeding_off: Vec<JobId>,
    /// Set to super-seed by a seeding goal met.
    pub super_seeding_on: Vec<JobId>,
}

impl TorrentSeedWrites {
    pub fn is_empty(&self) -> bool {
        self.left.is_empty()
            && self.verified.is_empty()
            && self.super_seeding_off.is_empty()
            && self.super_seeding_on.is_empty()
    }
}

// The statement that writes a torrent's ledger, when given; none when it
// is not. The peers and bans it begins with are written apart
// (`saved_peers::write_peers`).
fn resume_update(
    job_id: JobId,
    counters: Option<&TorrentCounters>,
) -> Result<Option<(String, Vec<SqlArg>)>, StateError> {
    let Some(counters) = counters else {
        return Ok(None);
    };
    let mut args = counter_args(counters)?;
    args.push(SqlArg::I64(stored(job_id.0)?));
    let sets: Vec<String> = COUNTER_COLUMNS
        .iter()
        .map(|column| format!("{column} = {{}}"))
        .collect();
    let sql = format!(
        "UPDATE torrent_counters SET {} WHERE job_id = {{}}",
        sets.join(", ")
    );
    Ok(Some((sql, args)))
}

// The ledger's columns of `torrent_counters`, in the order of
// [`counter_args`].
const COUNTER_COLUMNS: [&str; 9] = [
    "uploaded_bytes",
    "downloaded_bytes",
    "active_duration_s",
    "last_seen_complete_ms",
    "finished_duration_s",
    "last_activity_ms",
    "consecutive_seeding_s",
    "failed_bytes",
    "redundant_bytes",
];

fn counter_args(counters: &TorrentCounters) -> Result<Vec<SqlArg>, StateError> {
    Ok(vec![
        SqlArg::I64(stored(counters.uploaded_bytes)?),
        SqlArg::I64(stored(counters.downloaded_bytes)?),
        SqlArg::I64(stored(counters.active_duration_s)?),
        SqlArg::OptI64(counters.last_seen_complete_ms),
        SqlArg::I64(stored(counters.finished_duration_s)?),
        SqlArg::OptI64(counters.last_activity_ms),
        SqlArg::I64(stored(counters.consecutive_seeding_s)?),
        SqlArg::I64(stored(counters.failed_bytes)?),
        SqlArg::I64(stored(counters.redundant_bytes)?),
    ])
}

/// A batch of torrents' own settings, by column: each column is written
/// for the torrents it lists and no other (`Database::set_torrent_settings`).
#[derive(Debug, Default)]
pub struct TorrentSettingRows {
    pub forced: Vec<(JobId, bool)>,
    pub sequential: Vec<(JobId, bool)>,
    pub first_last_piece_first: Vec<(JobId, bool)>,
    pub super_seeding: Vec<(JobId, bool)>,
    pub upload_limit: Vec<(JobId, Option<u64>)>,
    pub download_limit: Vec<(JobId, Option<u64>)>,
    pub policy_override: Vec<(JobId, Option<SeedingPolicy>)>,
}

/// Whose held paths are read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Holders {
    Live,
    /// Those a removal left retiring too.
    All,
}

pub trait TorrentsPersistenceLiveHeldPathsInternalQueries {
    fn live_held_paths(
        &self,
        keys: &[PathBuf],
        but: Option<JobId>,
    ) -> Result<std::collections::BTreeSet<PathBuf>, StateError> {
        self.held_paths_of(keys, Holders::Live, but)
    }
    // The same of every torrent, one a removal left retiring too.
    fn held_paths(
        &self,
        keys: &[PathBuf],
    ) -> Result<std::collections::BTreeSet<PathBuf>, StateError> {
        self.held_paths_of(keys, Holders::All, None)
    }
    fn held_paths_of(
        &self,
        keys: &[PathBuf],
        holders: Holders,
        but: Option<JobId>,
    ) -> Result<std::collections::BTreeSet<PathBuf>, StateError>;
    fn set_torrents_held(&self, torrents: &[(JobId, Vec<String>)]) -> Result<(), StateError>;
    fn add_torrent_held(&self, job_id: JobId, held: &[String]) -> Result<(), StateError>;
    fn held_rows(&self, jobs: &[JobId]) -> Result<Vec<(JobId, String)>, StateError>;
    fn respell_held(&self, rows: &[(JobId, String, String)]) -> Result<(), StateError>;
    fn set_torrent_held(&self, job_id: JobId, held: Vec<String>) -> Result<(), StateError>;
}

impl<T: TorrentDatabase> TorrentsPersistenceLiveHeldPathsInternalQueries for T {
    // The paths live torrents hold (`torrent_held_paths`), never one a
    // removal left retiring, that are one of `keys`, lie under one, or are
    // above one, each key spelled as the filesystem spells it. Served by
    // the path index: one statement for the paths under each bind-sized
    // chunk of `keys`, and one for each chunk of the folders above them.
    // What comes back is bounded by what live torrents hold there, never by
    // how many share a folder above it.
    // Those of torrent `but` are left out.
    fn held_paths_of(
        &self,
        keys: &[PathBuf],
        holders: Holders,
        but: Option<JobId>,
    ) -> Result<std::collections::BTreeSet<PathBuf>, StateError> {
        use weaver_server_db::persistence::sql_runtime::SqlEngine;
        if keys.is_empty() {
            return Ok(Default::default());
        }
        let separator = std::path::MAIN_SEPARATOR;
        let after = char::from_u32(u32::from(separator) + 1).unwrap_or(separator);
        let under: Vec<(String, String, String)> = keys
            .iter()
            .map(|key| {
                let key = key.to_string_lossy().trim_end_matches(separator).to_owned();
                (
                    key.clone(),
                    format!("{key}{separator}"),
                    format!("{key}{after}"),
                )
            })
            .collect();
        let above: Vec<String> = keys
            .iter()
            .flat_map(|key| key.ancestors().skip(1))
            .map(|key| key.to_string_lossy().into_owned())
            .filter(|key| !key.is_empty())
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .collect();
        // No torrent has the id -1.
        let but = but
            .map(|job_id| stored(job_id.0))
            .transpose()?
            .unwrap_or(-1);
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            // Ordered by bytes on both engines, so a range over a folder's
            // path is the paths under it.
            let path = match datastore.engine() {
                SqlEngine::Sqlite => "h.path".to_owned(),
                SqlEngine::Postgres => "h.path COLLATE \"C\"".to_owned(),
            };
            let select = match holders {
                Holders::Live => {
                    "SELECT DISTINCT h.path FROM torrent_held_paths h \
                     JOIN torrents t ON t.job_id = h.job_id \
                     WHERE t.retiring IS NULL AND h.job_id <> {} AND"
                }
                Holders::All => {
                    "SELECT DISTINCT h.path FROM torrent_held_paths h WHERE h.job_id <> {} AND"
                }
            };
            let mut found = std::collections::BTreeSet::new();
            let rows_per = weaver_server_db::persistence::sql_runtime::max_rows_for_engine(
                datastore.engine(),
                3,
            )
            .saturating_sub(1)
            .max(1);
            for chunk in under.chunks(rows_per) {
                let filters = vec![
                    format!("{path} = {{}} OR ({path} >= {{}} AND {path} < {{}})");
                    chunk.len()
                ]
                .join(" OR ");
                let paths = chunk.iter().flat_map(|(key, from, to)| {
                    [
                        SqlArg::Text(key.clone()),
                        SqlArg::Text(from.clone()),
                        SqlArg::Text(to.clone()),
                    ]
                });
                let args: Vec<SqlArg> = [SqlArg::I64(but)].into_iter().chain(paths).collect();
                let rows = SqlRuntime::fetch_all(
                    datastore.read_exec(),
                    &format!("{select} ({filters})"),
                    &args,
                )
                .await?;
                for row in rows {
                    found.insert(PathBuf::from(row.text("path")?));
                }
            }
            let rows_per = weaver_server_db::persistence::sql_runtime::max_rows_for_engine(
                datastore.engine(),
                1,
            )
            .saturating_sub(1)
            .max(1);
            for chunk in above.chunks(rows_per) {
                let placeholders = vec!["{}"; chunk.len()].join(", ");
                let args: Vec<SqlArg> = [SqlArg::I64(but)]
                    .into_iter()
                    .chain(chunk.iter().cloned().map(SqlArg::Text))
                    .collect();
                let rows = SqlRuntime::fetch_all(
                    datastore.read_exec(),
                    &format!("{select} {path} IN ({placeholders})"),
                    &args,
                )
                .await?;
                for row in rows {
                    found.insert(PathBuf::from(row.text("path")?));
                }
            }
            Ok(found)
        })
    }

    // What each of `torrents` holds, in place of what it held, in one
    // transaction: its rows are its own from now on. A torrent named twice
    // holds what its last entry names. A DELETE and an UPDATE per
    // bind-sized chunk of torrents and a multi-row INSERT per chunk of
    // rows, whatever the number of torrents.
    fn set_torrents_held(&self, torrents: &[(JobId, Vec<String>)]) -> Result<(), StateError> {
        if torrents.is_empty() {
            return Ok(());
        }
        let mut last = std::collections::BTreeMap::new();
        for (job_id, held) in torrents {
            last.insert(stored(job_id.0)?, held);
        }
        let ids: Vec<i64> = last.keys().copied().collect();
        let rows: Vec<(i64, String)> = last
            .iter()
            .flat_map(|(id, held)| {
                held.iter()
                    .collect::<std::collections::BTreeSet<_>>()
                    .into_iter()
                    .map(|path| (*id, path.clone()))
            })
            .collect();
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, "set_torrents_held", |tx| {
                let (ids, rows) = (ids.clone(), rows.clone());
                Box::pin(async move {
                    // One bind is the flag, the rest the chunk's ids.
                    let ids_per =
                        weaver_server_db::persistence::sql_runtime::max_rows_for_tx(tx, 1).max(2)
                            - 1;
                    for chunk in ids.chunks(ids_per) {
                        let placeholders = vec!["{}"; chunk.len()].join(", ");
                        let args: Vec<SqlArg> = chunk.iter().copied().map(SqlArg::I64).collect();
                        tx.execute(
                            &format!(
                                "DELETE FROM torrent_held_paths WHERE job_id IN ({placeholders})"
                            ),
                            &args,
                        )
                        .await?;
                        let mut args = args;
                        args.insert(0, SqlArg::Bool(true));
                        tx.execute(
                            &format!(
                                "UPDATE torrents SET held_set = {{}} \
                                 WHERE job_id IN ({placeholders})"
                            ),
                            &args,
                        )
                        .await?;
                    }
                    let rows_per =
                        weaver_server_db::persistence::sql_runtime::max_rows_for_tx(tx, 2);
                    for chunk in rows.chunks(rows_per) {
                        let values = vec!["({}, {})"; chunk.len()].join(", ");
                        let args = chunk
                            .iter()
                            .flat_map(|(id, path)| [SqlArg::I64(*id), SqlArg::Text(path.clone())])
                            .collect::<Vec<_>>();
                        tx.execute(
                            &format!(
                                "INSERT INTO torrent_held_paths (job_id, path) VALUES {values} \
                                 ON CONFLICT (job_id, path) DO NOTHING"
                            ),
                            &args,
                        )
                        .await?;
                    }
                    Ok(())
                })
            })
            .await
        })
    }

    // `held` added to what the torrent holds, before its files move there,
    // and what it holds marked to be written again, in one transaction: a
    // file that reaches the new folder is held from the moment it does, and
    // a move that never ends leaves the next start to write what it holds.
    fn add_torrent_held(&self, job_id: JobId, held: &[String]) -> Result<(), StateError> {
        let id = stored(job_id.0)?;
        let held = held.to_vec();
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, "add_torrent_held", |tx| {
                let held = held.clone();
                Box::pin(async move {
                    insert_held_tx(tx, id, &held).await?;
                    tx.execute(
                        "UPDATE torrents SET held_set = {} WHERE job_id = {}",
                        &[SqlArg::Bool(false), SqlArg::I64(id)],
                    )
                    .await?;
                    Ok(())
                })
            })
            .await
        })
    }

    // What the torrents of `jobs` not leaving hold, each row as written:
    // one statement per bind-sized chunk, each by the table's key.
    fn held_rows(&self, jobs: &[JobId]) -> Result<Vec<(JobId, String)>, StateError> {
        if jobs.is_empty() {
            return Ok(Vec::new());
        }
        let jobs = jobs
            .iter()
            .map(|job_id| stored(job_id.0))
            .collect::<Result<Vec<_>, _>>()?;
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            let per = weaver_server_db::persistence::sql_runtime::max_rows_for_engine(
                datastore.engine(),
                1,
            );
            let mut held = Vec::new();
            for chunk in jobs.chunks(per) {
                let args: Vec<SqlArg> = chunk.iter().copied().map(SqlArg::I64).collect();
                let rows = SqlRuntime::fetch_all(
                    datastore.read_exec(),
                    &format!(
                        "SELECT h.job_id, h.path FROM torrent_held_paths h \
                           JOIN torrents t ON t.job_id = h.job_id \
                          WHERE t.retiring IS NULL AND h.job_id IN ({})",
                        vec!["{}"; chunk.len()].join(", ")
                    ),
                    &args,
                )
                .await?;
                for row in rows {
                    let id = u64::try_from(row.i64("job_id")?)
                        .map_err(|error| StateError::Database(error.to_string()))?;
                    held.push((JobId(id), row.text("path")?));
                }
            }
            Ok(held)
        })
    }

    // Each `(job, was, now)` row of what a torrent holds spelled `now` in
    // place of `was`, in one transaction: a row that is gone by then, as a
    // move or a removal took it, stays gone. Two statements per chunk,
    // whatever the number of torrents.
    fn respell_held(&self, rows: &[(JobId, String, String)]) -> Result<(), StateError> {
        if rows.is_empty() {
            return Ok(());
        }
        let rows = rows
            .iter()
            .map(|(job_id, was, now)| Ok((stored(job_id.0)?, was.clone(), now.clone())))
            .collect::<Result<Vec<_>, StateError>>()?;
        let datastore = self.borrow().datastore();
        let rows_per =
            weaver_server_db::persistence::sql_runtime::max_rows_for_engine(datastore.engine(), 3);
        self.borrow().run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, "respell_held", |tx| {
                let rows = rows.clone();
                Box::pin(async move {
                    for chunk in rows.chunks(rows_per) {
                        let values = vec!["({}, {}, {})"; chunk.len()].join(", ");
                        let args = chunk
                            .iter()
                            .flat_map(|(id, was, now)| {
                                [
                                    SqlArg::I64(*id),
                                    SqlArg::Text(was.clone()),
                                    SqlArg::Text(now.clone()),
                                ]
                            })
                            .collect::<Vec<_>>();
                        tx.execute(
                            &format!(
                                "WITH v (job_id, was, now) AS (VALUES {values}) \
                                 INSERT INTO torrent_held_paths (job_id, path) \
                                 SELECT v.job_id, v.now FROM v WHERE EXISTS \
                                 (SELECT 1 FROM torrent_held_paths h \
                                   WHERE h.job_id = v.job_id AND h.path = v.was) \
                                 ON CONFLICT (job_id, path) DO NOTHING"
                            ),
                            &args,
                        )
                        .await?;
                        let filters = vec!["(job_id = {} AND path = {})"; chunk.len()].join(" OR ");
                        let args = chunk
                            .iter()
                            .flat_map(|(id, was, _)| [SqlArg::I64(*id), SqlArg::Text(was.clone())])
                            .collect::<Vec<_>>();
                        tx.execute(
                            &format!("DELETE FROM torrent_held_paths WHERE {filters}"),
                            &args,
                        )
                        .await?;
                    }
                    Ok(())
                })
            })
            .await
        })
    }

    // One torrent's [`Self::set_torrents_held`].
    fn set_torrent_held(&self, job_id: JobId, held: Vec<String>) -> Result<(), StateError> {
        self.set_torrents_held(&[(job_id, held)])
    }
}

// `held` added to what torrent `id` holds, in `tx`, a bind-sized chunk per
// statement; a path it holds already stays one row.
async fn insert_held_tx(tx: &mut SqlTx<'_>, id: i64, held: &[String]) -> Result<(), StateError> {
    let held: Vec<&String> = held
        .iter()
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .collect();
    let engine = match tx {
        SqlTx::Sqlite(_) => weaver_server_db::persistence::sql_runtime::SqlEngine::Sqlite,
        SqlTx::Postgres(_) => weaver_server_db::persistence::sql_runtime::SqlEngine::Postgres,
    };
    let rows_per = weaver_server_db::persistence::sql_runtime::max_rows_for_engine(engine, 2);
    for chunk in held.chunks(rows_per) {
        let values = vec!["({}, {})"; chunk.len()].join(", ");
        let args = chunk
            .iter()
            .flat_map(|path| [SqlArg::I64(id), SqlArg::Text((*path).clone())])
            .collect::<Vec<_>>();
        tx.execute(
            &format!(
                "INSERT INTO torrent_held_paths (job_id, path) VALUES {values} \
                 ON CONFLICT (job_id, path) DO NOTHING"
            ),
            &args,
        )
        .await?;
    }
    Ok(())
}

// The web seeds magnet `id` holds before its metainfo, written in `tx` at
// their places in `pending`'s order, each URL sealed as a tracker URL is:
// one statement, since the list is bounded far below a statement's binds.
// A list past the bounds is refused, and nothing of it is written.
async fn insert_pending_web_seeds_tx(
    tx: &mut SqlTx<'_>,
    id: i64,
    pending: &[PendingWebSeed],
    key: Option<&weaver_server_db::persistence::encryption::EncryptionKey>,
) -> Result<(), StateError> {
    check_pending_web_seeds(pending)?;
    if pending.is_empty() {
        return Ok(());
    }
    let values = vec!["({}, {}, {}, {})"; pending.len()].join(", ");
    let mut args = Vec::with_capacity(pending.len() * 4);
    for (position, seed) in pending.iter().enumerate() {
        args.extend([
            SqlArg::I64(id),
            SqlArg::I64(position as i64),
            SqlArg::Text(super::sealed::seal_url(key, &seed.url)?),
            SqlArg::Text(named_by_str(seed.named_by).to_owned()),
        ]);
    }
    tx.execute(
        &format!(
            "INSERT INTO torrent_pending_web_seeds (job_id, position, url, named_by) \
             VALUES {values}"
        ),
        &args,
    )
    .await?;
    Ok(())
}

// A magnet's pending web seeds within their bounds: so many at most, and
// no URL longer than the bound.
fn check_pending_web_seeds(pending: &[PendingWebSeed]) -> Result<(), StateError> {
    if pending.len() > MAX_ADDED_WEB_SEEDS {
        return Err(StateError::Database(format!(
            "a magnet holds at most {MAX_ADDED_WEB_SEEDS} web seeds before its metainfo"
        )));
    }
    if pending
        .iter()
        .any(|seed| seed.url.len() > MAX_ADDED_WEB_SEED_URL_BYTES)
    {
        return Err(StateError::Database(format!(
            "a web seed URL is at most {MAX_ADDED_WEB_SEED_URL_BYTES} bytes"
        )));
    }
    Ok(())
}

// A page of the files a torrent keeps as placed, in their order: its job,
// then the page's size and how many it skips. Served by the table's key.
pub const TORRENT_OUTPUTS_PAGE: &str = "SELECT name FROM torrent_outputs WHERE job_id = {} \
                                        ORDER BY place LIMIT {} OFFSET {}";

// `names` taken from the files torrent `id` keeps as placed, in `tx`, a
// bind-sized chunk per statement.
async fn drop_outputs_tx(tx: &mut SqlTx<'_>, id: i64, names: &[String]) -> Result<(), StateError> {
    // The torrent's id takes one bind of each statement.
    let rows = weaver_server_db::persistence::sql_runtime::max_rows_for_tx(tx, 1)
        .saturating_sub(1)
        .max(1);
    for chunk in names.chunks(rows) {
        let placeholders = vec!["{}"; chunk.len()].join(", ");
        let mut args = vec![SqlArg::I64(id)];
        args.extend(chunk.iter().cloned().map(SqlArg::Text));
        tx.execute(
            &format!(
                "DELETE FROM torrent_outputs WHERE job_id = {{}} AND name IN ({placeholders})"
            ),
            &args,
        )
        .await?;
    }
    Ok(())
}

// `names` added after the files torrent `id` keeps as placed, in their
// order, in `tx`: a name it keeps already, or one listed twice, keeps its
// first place.
async fn add_outputs_tx(tx: &mut SqlTx<'_>, id: i64, names: &[String]) -> Result<(), StateError> {
    let mut seen = std::collections::HashSet::with_capacity(names.len());
    let names: Vec<&String> = names.iter().filter(|name| seen.insert(*name)).collect();
    if names.is_empty() {
        return Ok(());
    }
    let next = tx
        .fetch_optional(
            "SELECT CAST(COALESCE(MAX(place), -1) + 1 AS BIGINT) AS next \
             FROM torrent_outputs WHERE job_id = {}",
            &[SqlArg::I64(id)],
        )
        .await?
        .map(|row| row.i64("next"))
        .transpose()?
        .unwrap_or(0);
    insert_outputs_tx(tx, id, next, &names).await
}

// What torrent `id` keeps as placed, in `tx`, made `names` in their order:
// a name listed twice keeps its first place.
async fn replace_outputs_tx(
    tx: &mut SqlTx<'_>,
    id: i64,
    names: &[String],
) -> Result<(), StateError> {
    tx.execute(
        "DELETE FROM torrent_outputs WHERE job_id = {}",
        &[SqlArg::I64(id)],
    )
    .await?;
    let mut seen = std::collections::HashSet::with_capacity(names.len());
    let names: Vec<&String> = names.iter().filter(|name| seen.insert(*name)).collect();
    insert_outputs_tx(tx, id, 0, &names).await
}

// `names` placed for torrent `id` from place `first` on, in `tx`, a
// bind-sized chunk per statement; a name it keeps already is left where it
// is.
async fn insert_outputs_tx(
    tx: &mut SqlTx<'_>,
    id: i64,
    first: i64,
    names: &[&String],
) -> Result<(), StateError> {
    let rows = weaver_server_db::persistence::sql_runtime::max_rows_for_tx(tx, 3).max(1);
    let mut place = first;
    for chunk in names.chunks(rows) {
        let values = vec!["({}, {}, {})"; chunk.len()].join(", ");
        let mut args = Vec::with_capacity(chunk.len() * 3);
        for name in chunk {
            args.extend([
                SqlArg::I64(id),
                SqlArg::I64(place),
                SqlArg::Text((*name).clone()),
            ]);
            place += 1;
        }
        tx.execute(
            &format!(
                "INSERT INTO torrent_outputs (job_id, place, name) VALUES {values} \
                 ON CONFLICT (job_id, name) DO NOTHING"
            ),
            &args,
        )
        .await?;
    }
    Ok(())
}

/// One torrent's checkpoint as
/// [`TorrentsPersistenceInsertPlacedTorrentInternalQueries::save_torrent_checkpoints`]
/// writes it with others: the pieces it has in its files, the times of the
/// files `stamps` names as taken with them (none for a file with no usable
/// time), its ledger, the save of the peers and bans it begins with, and,
/// as their own writes failed to keep them, how many times its download
/// ended and whether its unpacking is over. Each part is written only when
/// given.
#[derive(Debug)]
pub struct TorrentCheckpoint {
    pub job_id: JobId,
    pub pieces: Option<Kept>,
    pub stamps: Vec<(u32, Option<i64>)>,
    pub counters: Option<TorrentCounters>,
    pub peers: Option<PeersDelta>,
    pub row: Option<(u64, bool, Option<UnpackEnd>)>,
}

// A batch of checkpoints as rows, each part of every torrent gathered so a
// statement writes it for many.
#[derive(Default)]
struct CheckpointRows {
    pieces: Vec<(i64, Vec<SqlArg>)>,
    timed: Vec<(i64, i64, i64)>,
    untimed: Vec<(i64, i64)>,
    counters: Vec<(i64, Vec<SqlArg>)>,
    peers: Vec<PeersDelta>,
    ends: Vec<(i64, Vec<SqlArg>)>,
    unpacked: Vec<(i64, Vec<SqlArg>)>,
    unpack_over: Vec<(i64, Vec<SqlArg>)>,
}

impl CheckpointRows {
    fn of(checkpoints: Vec<TorrentCheckpoint>) -> Result<Self, StateError> {
        let mut rows = Self::default();
        for checkpoint in checkpoints {
            let id = stored(checkpoint.job_id.0)?;
            if let Some(kept) = checkpoint.pieces {
                rows.pieces.push((
                    id,
                    vec![
                        SqlArg::OptBytes(Some(kept.bits)),
                        SqlArg::Bool(kept.checking),
                    ],
                ));
            }
            for (file, time) in checkpoint.stamps {
                match time {
                    Some(time) => rows.timed.push((id, i64::from(file), time)),
                    None => rows.untimed.push((id, i64::from(file))),
                }
            }
            if let Some(counters) = &checkpoint.counters {
                rows.counters.push((id, counter_args(counters)?));
            }
            rows.peers.extend(checkpoint.peers);
            if let Some((ends, over, end)) = checkpoint.row {
                let ends = stored(ends)?;
                rows.ends
                    .push((id, vec![SqlArg::I64(ends), SqlArg::I64(ends)]));
                match (over, end) {
                    (false, _) => {}
                    (true, Some(end)) => rows.unpacked.push((id, unpack_end_args(&end))),
                    (true, None) => rows.unpack_over.push((id, vec![SqlArg::Bool(true)])),
                }
            }
        }
        Ok(rows)
    }

    fn is_empty(&self) -> bool {
        self.pieces.is_empty()
            && self.timed.is_empty()
            && self.untimed.is_empty()
            && self.counters.is_empty()
            && self.peers.is_empty()
            && self.ends.is_empty()
            && self.unpacked.is_empty()
            && self.unpack_over.is_empty()
    }

    // Writes every part in `tx`, each in statements of many torrents, never
    // one a torrent. A torrent gone meanwhile takes no row. Returns the
    // statements it took.
    async fn write(&self, tx: &mut SqlTx<'_>) -> Result<u64, StateError> {
        let engine = match tx {
            SqlTx::Sqlite(_) => SqlEngine::Sqlite,
            SqlTx::Postgres(_) => SqlEngine::Postgres,
        };
        let mut statements = update_by_job_tx(
            tx,
            "torrent_counters",
            &[("pieces", "{}"), ("pieces_checking", "{}")],
            &self.pieces,
            |(_, args)| match args.first() {
                Some(SqlArg::OptBytes(Some(bits))) => bits.len(),
                _ => 0,
            },
        )
        .await?;
        for chunk in self.timed.chunks(max_rows_for_engine(engine, 3)) {
            let values = vec!["({}, {}, {})"; chunk.len()].join(", ");
            let args: Vec<SqlArg> = chunk
                .iter()
                .flat_map(|(id, file, time)| {
                    [SqlArg::I64(*id), SqlArg::I64(*file), SqlArg::I64(*time)]
                })
                .collect();
            tx.execute(
                &format!(
                    "WITH v (job_id, file, modified_ns) AS (VALUES {values}) \
                     INSERT INTO torrent_file_stamps (job_id, file, modified_ns) \
                     SELECT t.job_id, v.file, v.modified_ns FROM v, torrents t \
                     WHERE t.job_id = v.job_id \
                     ON CONFLICT (job_id, file) DO UPDATE SET modified_ns = excluded.modified_ns"
                ),
                &args,
            )
            .await?;
            statements += 1;
        }
        let row = match engine {
            SqlEngine::Sqlite => "({}, {})",
            SqlEngine::Postgres => "(CAST({} AS BIGINT), CAST({} AS BIGINT))",
        };
        for chunk in self.untimed.chunks(max_rows_for_engine(engine, 2)) {
            let values = vec![row; chunk.len()].join(", ");
            let args: Vec<SqlArg> = chunk
                .iter()
                .flat_map(|(id, file)| [SqlArg::I64(*id), SqlArg::I64(*file)])
                .collect();
            tx.execute(
                &format!(
                    "DELETE FROM torrent_file_stamps WHERE (job_id, file) IN (VALUES {values})"
                ),
                &args,
            )
            .await?;
            statements += 1;
        }
        let counters: Vec<(&str, &str)> = COUNTER_COLUMNS
            .iter()
            .map(|column| (*column, "{}"))
            .collect();
        statements +=
            update_by_job_tx(tx, "torrent_counters", &counters, &self.counters, |_| 0).await?;
        if !self.peers.is_empty() {
            statements += super::saved_peers::write_peers(&mut tx.conn(), &self.peers)
                .await?
                .statements;
        }
        // Both only go up: neither takes the row back below what it holds.
        statements += update_by_job_tx(
            tx,
            "torrents",
            &[(
                "download_ends",
                "CASE WHEN download_ends < {} THEN {} ELSE download_ends END",
            )],
            &self.ends,
            |_| 0,
        )
        .await?;
        statements += update_by_job_tx(
            tx,
            "torrents",
            &[
                ("unpack_over", "{}"),
                ("unpack_end", "{}"),
                ("unpack_why", "{}"),
                ("unpack_cause", "{}"),
            ],
            &self.unpacked,
            |_| 0,
        )
        .await?;
        statements += update_by_job_tx(
            tx,
            "torrents",
            &[("unpack_over", "{}")],
            &self.unpack_over,
            |_| 0,
        )
        .await?;
        Ok(statements)
    }
}

// Sets each of `columns` of `table`, each a column and the expression its
// value is, its binds `{}`, for each torrent of `rows`, each its id and the
// binds of every column's expression in order. As `UPDATE ... CASE`
// statements of as many rows as their binds allow and, past one row, at
// most `VALUES_PER_STATEMENT_BYTES` of `weight`. Each id is named once.
// Returns the statements it took.
async fn update_by_job_tx(
    tx: &mut SqlTx<'_>,
    table: &str,
    columns: &[(&str, &str)],
    rows: &[(i64, Vec<SqlArg>)],
    weight: impl Fn(&(i64, Vec<SqlArg>)) -> usize,
) -> Result<u64, StateError> {
    let binds: Vec<usize> = columns
        .iter()
        .map(|(_, value)| value.matches("{}").count())
        .collect();
    // Each column's arm takes the id and its binds, and the list the id.
    let per_row = binds.iter().sum::<usize>() + columns.len() + 1;
    let mut statements = 0;
    for chunk in super::saved_peers::sized_chunks(
        rows,
        weaver_server_db::persistence::sql_runtime::max_rows_for_tx(tx, per_row),
        &weight,
    ) {
        let mut sets = Vec::with_capacity(columns.len());
        let mut args = Vec::with_capacity(chunk.len() * per_row);
        let mut at = 0;
        for ((column, value), binds) in columns.iter().zip(&binds) {
            sets.push(format!(
                "{column} = CASE job_id {}END",
                format!("WHEN {{}} THEN {value} ").repeat(chunk.len())
            ));
            for (id, values) in chunk {
                args.push(SqlArg::I64(*id));
                args.extend(values[at..at + binds].iter().cloned());
            }
            at += binds;
        }
        args.extend(chunk.iter().map(|(id, _)| SqlArg::I64(*id)));
        tx.execute(
            &format!(
                "UPDATE {table} SET {} WHERE job_id IN ({})",
                sets.join(", "),
                vec!["{}"; chunk.len()].join(", ")
            ),
            &args,
        )
        .await?;
        statements += 1;
    }
    Ok(statements)
}

pub fn stored(value: u64) -> Result<i64, StateError> {
    i64::try_from(value)
        .map_err(|_| StateError::Database(format!("{value} exceeds the database range")))
}

// What was on disk before a torrent's files, as JSON; NULL when nothing.
// Removes the torrent with its files, trackers, ledger and checkpoint, in
// `tx`. Returns whether it was there.
pub async fn delete_torrent_tx(tx: &mut SqlTx<'_>, id: i64) -> Result<bool, StateError> {
    let changed = tx
        .execute("DELETE FROM torrents WHERE job_id = {}", &[SqlArg::I64(id)])
        .await?;
    tx.execute(
        "DELETE FROM torrent_held_paths WHERE job_id = {}",
        &[SqlArg::I64(id)],
    )
    .await?;
    weaver_server_jobs::jobs::attribute_store::delete(tx, &[id]).await?;
    for table in weaver_server_base::jobs::graph_checkpoint::TABLES {
        tx.execute(
            &format!("DELETE FROM {table} WHERE job_id = {{}}"),
            &[SqlArg::I64(id)],
        )
        .await?;
    }
    Ok(changed > 0)
}

// `delete_torrent_tx` of each of `ids`, in `tx`: one statement per table
// and bind-sized chunk. Returns how many torrents were there.
pub async fn delete_torrents_tx(tx: &mut SqlTx<'_>, ids: &[i64]) -> Result<u64, StateError> {
    use weaver_server_history::history::persistence::delete_by_job_tx;
    let changed = delete_by_job_tx(tx, "torrents", ids).await?;
    delete_by_job_tx(tx, "torrent_held_paths", ids).await?;
    weaver_server_jobs::jobs::attribute_store::delete(tx, ids).await?;
    for table in weaver_server_base::jobs::graph_checkpoint::TABLES {
        delete_by_job_tx(tx, table, ids).await?;
    }
    Ok(changed)
}

// A rename's file names, in the transaction that records it: `named`
// (file, name) written over what was there, a row for each file of
// `unnamed` removed. Chunked under the bind limit, a statement per chunk,
// never per file.
async fn save_file_names(
    tx: &mut SqlTx<'_>,
    id: i64,
    named: &[(i64, String)],
    unnamed: &[i64],
) -> Result<(), StateError> {
    // The torrent's id takes one bind of each statement.
    let rows = weaver_server_db::persistence::sql_runtime::max_rows_for_tx(tx, 2)
        .saturating_sub(1)
        .max(1);
    for chunk in named.chunks(rows) {
        let values = vec!["({}, {})"; chunk.len()].join(", ");
        let mut args = Vec::with_capacity(chunk.len() * 2 + 1);
        for (file, name) in chunk {
            args.extend([SqlArg::I64(*file), SqlArg::Text(name.clone())]);
        }
        args.push(SqlArg::I64(id));
        tx.execute(
            &format!(
                "WITH v (file_index, name) AS (VALUES {values}) \
                 INSERT INTO torrent_file_names (job_id, file_index, name) \
                 SELECT t.job_id, v.file_index, v.name FROM v, torrents t \
                 WHERE t.job_id = {{}} \
                 ON CONFLICT (job_id, file_index) DO UPDATE SET name = excluded.name"
            ),
            &args,
        )
        .await?;
    }
    let rows = weaver_server_db::persistence::sql_runtime::max_rows_for_tx(tx, 1)
        .saturating_sub(1)
        .max(1);
    for chunk in unnamed.chunks(rows) {
        let placeholders = vec!["{}"; chunk.len()].join(", ");
        let mut args = vec![SqlArg::I64(id)];
        args.extend(chunk.iter().copied().map(SqlArg::I64));
        tx.execute(
            &format!(
                "DELETE FROM torrent_file_names WHERE job_id = {{}} AND file_index IN ({placeholders})"
            ),
            &args,
        )
        .await?;
    }
    Ok(())
}

// What was there before, written even when nothing was: a row whose
// `adopted` was never written (a row from before it was kept) reads as not
// known, never as nothing there (`retiring_row`).
fn adopted_text(adopted: &super::model::Adopted) -> Result<Option<String>, StateError> {
    Some(serde_json::to_string(adopted))
        .transpose()
        .map_err(|error| StateError::Database(error.to_string()))
}

fn torrent_args(torrent: &TorrentRecord) -> Result<Vec<SqlArg>, StateError> {
    let policy_override = SeedingPolicy::kept(torrent.policy_override)
        .map(|policy| serde_json::to_string(&policy))
        .transpose()
        .map_err(|error| StateError::Database(error.to_string()))?;
    Ok(vec![
        SqlArg::I64(stored(torrent.job_id.0)?),
        SqlArg::OptBytes(torrent.infohash_v1.map(|hash| hash.to_vec())),
        SqlArg::OptBytes(torrent.infohash_v2.map(|hash| hash.to_vec())),
        SqlArg::Text(torrent.name.clone()),
        SqlArg::OptText(torrent.custom_name.clone()),
        SqlArg::Text(torrent.source.as_str().to_string()),
        SqlArg::OptI64(torrent.category_id.map(i64::from)),
        SqlArg::I64(torrent.added_at_ms),
        SqlArg::Text(torrent.kept.as_str().to_string()),
        SqlArg::Bool(torrent.forced),
        SqlArg::OptI64(torrent.completed_at_ms),
        SqlArg::OptText(torrent.storage_dir.clone()),
        SqlArg::OptText(policy_override),
        SqlArg::OptBool(torrent.unpack),
        SqlArg::OptBool(torrent.unpack_in_force),
        SqlArg::OptI64(torrent.upload_limit.map(stored).transpose()?),
        SqlArg::OptI64(torrent.download_limit.map(stored).transpose()?),
        SqlArg::Bool(torrent.sequential),
        SqlArg::Bool(torrent.first_last_piece_first),
        SqlArg::Bool(torrent.super_seeding),
        SqlArg::OptText(torrent.save_path.clone()),
        SqlArg::OptText(
            torrent
                .content_layout
                .map(|layout| layout.as_str().to_owned()),
        ),
        SqlArg::OptText(torrent.files_dir.clone()),
        SqlArg::Bool(torrent.seed_mode),
        SqlArg::OptText(torrent.move_to.clone()),
        SqlArg::I64(torrent.queue_position),
        SqlArg::OptI64(torrent.pool_member.map(i64::from)),
        SqlArg::Bool(torrent.private),
        SqlArg::Bool(torrent.unpack_over),
        SqlArg::I64(stored(torrent.download_ends)?),
        SqlArg::OptText(
            torrent
                .unpack_end
                .as_ref()
                .map(|end| end.result.as_str().to_owned()),
        ),
        SqlArg::OptText(torrent.unpack_end.as_ref().and_then(|end| end.why.clone())),
        SqlArg::OptText(
            torrent
                .unpack_end
                .as_ref()
                .and_then(|end| end.cause)
                .map(|cause| cause.as_str().to_owned()),
        ),
        SqlArg::Bool(torrent.i2p),
    ])
}

// The values that mark a torrent's unpacking over as `end`: whether it is
// over, how it came out, why and its code, in that order.
fn unpack_end_args(end: &UnpackEnd) -> Vec<SqlArg> {
    vec![
        SqlArg::Bool(true),
        SqlArg::Text(end.result.as_str().to_owned()),
        SqlArg::OptText(end.why.clone()),
        SqlArg::OptText(end.cause.map(|cause| cause.as_str().to_owned())),
    ]
}

pub trait TorrentsPersistenceInsertTorrentQueries {
    fn insert_torrent(
        &self,
        torrent: &TorrentRecord,
        trackers: &[TrackerEntry],
    ) -> Result<TorrentInsert, StateError>;
    fn update_torrent_intent(
        &self,
        job_id: JobId,
        intent: TorrentIntent,
    ) -> Result<bool, StateError>;
    fn set_torrent_completed(
        &self,
        job_id: JobId,
        at_ms: i64,
        download_ends: u64,
    ) -> Result<bool, StateError>;
    fn set_torrent_unpack_end(&self, job_id: JobId, end: &UnpackEnd) -> Result<bool, StateError>;
    fn set_torrent_levels_and_completion(
        &self,
        job_id: JobId,
        levels: &[FilePriority],
        completed_at_ms: Option<i64>,
        queue_position: i64,
        unpack_over: bool,
    ) -> Result<bool, StateError>;
    fn update_torrent_counters(
        &self,
        job_id: JobId,
        counters: &TorrentCounters,
    ) -> Result<bool, StateError>;
    fn save_torrent_peers(&self, job_id: JobId, peers: &PeersDelta) -> Result<bool, StateError>;
    fn save_torrent_resume(
        &self,
        job_id: JobId,
        counters: Option<&TorrentCounters>,
        peers: Option<&PeersDelta>,
    ) -> Result<bool, StateError>;
    fn delete_torrent(&self, job_id: JobId) -> Result<bool, StateError>;
    fn set_torrent_category(
        &self,
        job_id: JobId,
        category_id: Option<u32>,
    ) -> Result<bool, StateError>;
    fn set_torrent_forced(&self, job_id: JobId, forced: bool) -> Result<bool, StateError>;
    fn set_torrent_policy_override(
        &self,
        job_id: JobId,
        policy_override: Option<SeedingPolicy>,
    ) -> Result<bool, StateError>;
    fn set_torrent_trackers(
        &self,
        job_id: JobId,
        trackers: &[TrackerEntry],
    ) -> Result<bool, StateError>;
    fn set_torrent_unpack_in_force(&self, job_id: JobId, unpack: bool) -> Result<bool, StateError>;
    fn set_torrent_pending_web_seeds(
        &self,
        job_id: JobId,
        pending: &[PendingWebSeed],
    ) -> Result<bool, StateError>;
    #[allow(clippy::too_many_arguments)]
    fn set_torrent_metainfo(
        &self,
        job_id: JobId,
        infohash_v1: Option<[u8; 20]>,
        infohash_v2: Option<[u8; 32]>,
        name: &str,
        metainfo: &[u8],
        private: bool,
        storage_dir: &str,
        files_dir: Option<&str>,
        trackers: &[TrackerEntry],
        held: &[String],
        adopted: &super::model::Adopted,
        peers: Option<&ResumePeers>,
        operator_web_seeds: &[String],
    ) -> Result<PathsWritten, StateError>;
    fn set_torrent_storage_dir(&self, job_id: JobId, dir: &str) -> Result<bool, StateError>;
    fn take_up_torrent_dir(
        &self,
        job_id: JobId,
        dir: &str,
        adopted: Option<&super::model::Adopted>,
    ) -> Result<PathsWritten, StateError>;
    fn record_torrent_dir_move(
        &self,
        job_id: JobId,
        dir: &str,
        carried: Carried,
    ) -> Result<bool, StateError>;
    fn set_torrent_metainfo_bytes(
        &self,
        job_id: JobId,
        metainfo: &[u8],
        operator_web_seeds: &[String],
    ) -> Result<bool, StateError>;
    fn set_torrent_rate_limits(
        &self,
        job_id: JobId,
        upload: Option<Option<u64>>,
        download: Option<Option<u64>>,
    ) -> Result<bool, StateError>;
    fn set_torrent_file_priorities(
        &self,
        job_id: JobId,
        levels: &[FilePriority],
    ) -> Result<bool, StateError>;
    fn set_torrent_sequential(&self, job_id: JobId, on: bool) -> Result<bool, StateError>;
    fn set_torrent_first_last_piece_first(
        &self,
        job_id: JobId,
        on: bool,
    ) -> Result<bool, StateError>;
    fn set_torrent_super_seeding(&self, job_id: JobId, on: bool) -> Result<bool, StateError>;
    fn mark_torrents_i2p(&self, job_ids: &[JobId]) -> Result<(), StateError>;
    fn set_torrent_files_dir(&self, job_id: JobId, dir: Option<&str>) -> Result<bool, StateError>;
    fn set_torrent_save_path(&self, job_id: JobId, dir: Option<&str>) -> Result<bool, StateError>;
    fn clear_torrent_seed_mode(&self, job_id: JobId) -> Result<bool, StateError>;
    fn set_torrent_seed_verified(&self, job_id: JobId, pieces: &[u8]) -> Result<bool, StateError>;
    fn torrent_seed_verified(&self, job_id: JobId) -> Result<Option<Vec<u8>>, StateError>;
    fn set_torrent_pool_member(
        &self,
        job_id: JobId,
        member: Option<u32>,
    ) -> Result<bool, StateError>;
    fn set_torrent_route_pins(
        &self,
        pins: &[(JobId, Option<u32>)],
        i2p: &[JobId],
    ) -> Result<(), StateError>;
    fn clear_torrent_move_to(&self, job_id: JobId) -> Result<bool, StateError>;
    fn set_torrent_queue_positions(&self, positions: &[(JobId, i64)]) -> Result<(), StateError>;
    fn torrent_peers(&self, job_id: JobId) -> Result<ResumePeers, StateError>;
    fn torrent_saved_peers(&self, job_id: JobId) -> Result<(ResumePeers, PeersSaved), StateError>;
}

impl<T: TorrentDatabase> TorrentsPersistenceInsertTorrentQueries for T {
    // Add a torrent with its trackers and an empty seeding ledger,
    // unless a torrent with the same infohash is already a job.
    fn insert_torrent(
        &self,
        torrent: &TorrentRecord,
        trackers: &[TrackerEntry],
    ) -> Result<TorrentInsert, StateError> {
        self.insert_placed_torrent(
            torrent,
            trackers,
            &super::model::Adopted::default(),
            None,
            BeginsWith::default(),
        )?
        .confirmed()
    }

    // What the operator asked of the torrent, and no other column: its
    // completion is written apart, so a pause racing a completion keeps
    // both. Returns whether the torrent exists.
    fn update_torrent_intent(
        &self,
        job_id: JobId,
        intent: TorrentIntent,
    ) -> Result<bool, StateError> {
        let args = vec![
            SqlArg::Text(intent.as_str().to_string()),
            SqlArg::I64(stored(job_id.0)?),
        ];
        self.set_torrent_column("state", args)
    }

    // When the torrent completed, and how many times its download has
    // ended, in one write. Returns whether the torrent exists.
    fn set_torrent_completed(
        &self,
        job_id: JobId,
        at_ms: i64,
        download_ends: u64,
    ) -> Result<bool, StateError> {
        let args = vec![
            SqlArg::I64(at_ms),
            SqlArg::I64(stored(download_ends)?),
            SqlArg::I64(stored(job_id.0)?),
        ];
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking(async move {
            let changed = SqlRuntime::execute(
                datastore.write_exec(),
                "UPDATE torrents SET completed_at_ms = {}, download_ends = {} WHERE job_id = {}",
                &args,
            )
            .await?;
            Ok(changed > 0)
        })
    }

    // The torrent's unpacking is over, as `end` says it came out: the mark
    // an unpacking that ended with no placing written keeps. Returns
    // whether the torrent exists.
    fn set_torrent_unpack_end(&self, job_id: JobId, end: &UnpackEnd) -> Result<bool, StateError> {
        let mut args = unpack_end_args(end);
        args.push(SqlArg::I64(stored(job_id.0)?));
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking(async move {
            let changed = SqlRuntime::execute(
                datastore.write_exec(),
                "UPDATE torrents SET unpack_over = {}, unpack_end = {}, unpack_why = {}, \
                 unpack_cause = {} WHERE job_id = {}",
                &args,
            )
            .await?;
            Ok(changed > 0)
        })
    }

    // The torrent's files' levels, when it completed, its place in the
    // download queue and whether its unpacking is over, in one write: a
    // complete torrent that now wants a file it lacks downloads again, short
    // of complete at the end of the queue, with its unpacking over, and one
    // whose change of levels did not land is put back as it was. Returns
    // whether the torrent exists.
    fn set_torrent_levels_and_completion(
        &self,
        job_id: JobId,
        levels: &[FilePriority],
        completed_at_ms: Option<i64>,
        queue_position: i64,
        unpack_over: bool,
    ) -> Result<bool, StateError> {
        let args = vec![
            SqlArg::OptText(file_priorities_str(levels)),
            SqlArg::OptI64(completed_at_ms),
            SqlArg::I64(queue_position),
            SqlArg::Bool(unpack_over),
            SqlArg::I64(stored(job_id.0)?),
        ];
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking(async move {
            let changed = SqlRuntime::execute(
                datastore.write_exec(),
                "UPDATE torrents SET file_priorities = {}, completed_at_ms = {}, \
                 queue_position = {}, unpack_over = {} WHERE job_id = {}",
                &args,
            )
            .await?;
            Ok(changed > 0)
        })
    }

    // The torrent's ledger. Returns whether the torrent exists.
    fn update_torrent_counters(
        &self,
        job_id: JobId,
        counters: &TorrentCounters,
    ) -> Result<bool, StateError> {
        self.save_torrent_resume(job_id, Some(counters), None)
    }

    // The save of the peers and bans a torrent begins its next start with.
    // Returns whether the torrent exists.
    fn save_torrent_peers(&self, job_id: JobId, peers: &PeersDelta) -> Result<bool, StateError> {
        self.save_torrent_resume(job_id, None, Some(peers))
    }

    // What a torrent's next start reads as it ran: its ledger, and the
    // save of the peers and bans it begins with, each written only when
    // given, in one transaction. Neither is in the row that holds the
    // metainfo, so writing them as the torrent runs never writes the
    // metainfo again. Returns whether the torrent exists.
    fn save_torrent_resume(
        &self,
        job_id: JobId,
        counters: Option<&TorrentCounters>,
        peers: Option<&PeersDelta>,
    ) -> Result<bool, StateError> {
        let update = resume_update(job_id, counters)?;
        if update.is_none() && peers.is_none() {
            return Ok(false);
        }
        let id = stored(job_id.0)?;
        let peers = peers.cloned();
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, "save_torrent_resume", |tx| {
                let update = update.clone();
                let peers = peers.clone();
                Box::pin(async move {
                    // The ledger's update says whether the torrent is
                    // there; without one, a read of its key does.
                    let there = match &update {
                        Some((sql, args)) => tx.execute(sql, args).await? > 0,
                        None => tx
                            .fetch_optional(
                                "SELECT job_id FROM torrent_counters WHERE job_id = {}",
                                &[SqlArg::I64(id)],
                            )
                            .await?
                            .is_some(),
                    };
                    if !there {
                        return Ok(false);
                    }
                    if let Some(peers) = &peers {
                        super::saved_peers::write_peers(
                            &mut tx.conn(),
                            std::slice::from_ref(peers),
                        )
                        .await?;
                    }
                    Ok(true)
                })
            })
            .await
        })
    }

    // Removes the torrent with its files, trackers, ledger and checkpoint.
    fn delete_torrent(&self, job_id: JobId) -> Result<bool, StateError> {
        let id = stored(job_id.0)?;
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, "delete_torrent", |tx| {
                Box::pin(async move { delete_torrent_tx(tx, id).await })
            })
            .await
        })
    }

    // The torrent's category. Returns whether the torrent exists.
    fn set_torrent_category(
        &self,
        job_id: JobId,
        category_id: Option<u32>,
    ) -> Result<bool, StateError> {
        let args = vec![
            SqlArg::OptI64(category_id.map(i64::from)),
            SqlArg::I64(stored(job_id.0)?),
        ];
        self.set_torrent_column("category_id", args)
    }

    // Whether the torrent runs past the download queue. Returns whether the
    // torrent exists.
    fn set_torrent_forced(&self, job_id: JobId, forced: bool) -> Result<bool, StateError> {
        let args = vec![SqlArg::Bool(forced), SqlArg::I64(stored(job_id.0)?)];
        self.set_torrent_column("forced", args)
    }

    // The torrent's own seeding policy; one whose every leaf inherits is
    // kept as none. Returns whether the torrent exists.
    fn set_torrent_policy_override(
        &self,
        job_id: JobId,
        policy_override: Option<SeedingPolicy>,
    ) -> Result<bool, StateError> {
        let policy_override = SeedingPolicy::kept(policy_override)
            .map(|policy| serde_json::to_string(&policy))
            .transpose()
            .map_err(|error| StateError::Database(error.to_string()))?;
        let args = vec![
            SqlArg::OptText(policy_override),
            SqlArg::I64(stored(job_id.0)?),
        ];
        self.set_torrent_column("policy_override", args)
    }

    // The torrent's trackers, as edited (libtorrent `write_resume_data`
    // keeps them as its `trackers` and `tiers`). Returns whether the torrent
    // exists.
    fn set_torrent_trackers(
        &self,
        job_id: JobId,
        trackers: &[TrackerEntry],
    ) -> Result<bool, StateError> {
        let edit = TrackerEdit::new(job_id, trackers.to_vec(), false);
        Ok(self
            .set_torrents_trackers(vec![edit])?
            .confirmed()?
            .written
            .contains(&job_id))
    }

    // The web seeds a magnet holds before its metainfo, as edited, in their
    // order, in one transaction. Nothing is written for a torrent that has
    // its metainfo, whose `url-list` holds its web seeds. Returns whether
    // the list was written: false for no such torrent, or one with its
    // metainfo.
    fn set_torrent_pending_web_seeds(
        &self,
        job_id: JobId,
        pending: &[PendingWebSeed],
    ) -> Result<bool, StateError> {
        let id = stored(job_id.0)?;
        check_pending_web_seeds(pending)?;
        let pending = pending.to_vec();
        let key = self.borrow().encryption_key().cloned();
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, "set_torrent_pending_web_seeds", |tx| {
                let pending = pending.clone();
                let key = key.clone();
                Box::pin(async move {
                    let pending_magnet = tx
                        .fetch_optional(
                            "SELECT t.job_id FROM torrents t \
                              WHERE t.job_id = {} AND NOT EXISTS \
                                    (SELECT 1 FROM torrent_metainfo m WHERE m.job_id = t.job_id)",
                            &[SqlArg::I64(id)],
                        )
                        .await?;
                    if pending_magnet.is_none() {
                        return Ok(false);
                    }
                    tx.execute(
                        "DELETE FROM torrent_pending_web_seeds WHERE job_id = {}",
                        &[SqlArg::I64(id)],
                    )
                    .await?;
                    insert_pending_web_seeds_tx(tx, id, &pending, key.as_ref()).await?;
                    Ok(true)
                })
            })
            .await
        })
    }

    // Whether the torrent's archives are extracted, fixed when its job is
    // built. Returns whether the torrent exists.
    fn set_torrent_unpack_in_force(&self, job_id: JobId, unpack: bool) -> Result<bool, StateError> {
        let args = vec![SqlArg::Bool(unpack), SqlArg::I64(stored(job_id.0)?)];
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking(async move {
            let changed = SqlRuntime::execute(
                datastore.write_exec(),
                "UPDATE torrents SET unpack_in_force = {} WHERE job_id = {}",
                &args,
            )
            .await?;
            Ok(changed > 0)
        })
    }

    // A magnet's metainfo once its peers sent it: the hashes and name it
    // carries, the file and whether it marks the torrent private, the
    // directory its files go to and the folder they
    // sit in when that is not it, the files and trackers it lists, and what
    // it holds there (`torrent_held_paths`), and, when given, the peers and
    // bans its first start begins with, all in one transaction: a crash
    // leaves the torrent holding its whole folder as a magnet does, or what
    // its files are, never a row with the files known and the paths not,
    // nor a metainfo whose fetch's peers are lost. The web seeds it held
    // before (`torrent_pending_web_seeds`) are deleted in it: the metainfo's
    // `url-list` holds them from here. Nothing is written while one of its
    // files is one a torrent on its way out is about to delete.
    fn set_torrent_metainfo(
        &self,
        job_id: JobId,
        infohash_v1: Option<[u8; 20]>,
        infohash_v2: Option<[u8; 32]>,
        name: &str,
        metainfo: &[u8],
        private: bool,
        storage_dir: &str,
        files_dir: Option<&str>,
        trackers: &[TrackerEntry],
        held: &[String],
        adopted: &super::model::Adopted,
        peers: Option<&ResumePeers>,
        operator_web_seeds: &[String],
    ) -> Result<PathsWritten, StateError> {
        let id = stored(job_id.0)?;
        // The peers and bans written whole, as `PeersSaved::written` holds
        // them after: what the torrent held before is not read.
        let resume = peers
            .map(|peers| {
                PeersSaved::unknown()
                    .delta(id, peers)
                    .map(|(delta, _)| delta)
            })
            .transpose()?;
        let operator = operator_web_seeds.to_vec();
        let adopted = adopted_text(adopted)?;
        let key = self.borrow().encryption_key().cloned();
        let files = Arc::new(FileRows::of_stored(job_id, metainfo));
        let [title, bare] = super::title_key::title_args(name, files.only());
        let head = vec![
            SqlArg::OptBytes(infohash_v1.map(|hash| hash.to_vec())),
            SqlArg::OptBytes(infohash_v2.map(|hash| hash.to_vec())),
            SqlArg::Text(name.to_owned()),
            SqlArg::Bool(private),
            SqlArg::Text(storage_dir.to_owned()),
            SqlArg::OptText(files_dir.map(str::to_owned)),
            SqlArg::Bool(true),
            SqlArg::OptText(adopted),
            title,
            bare,
            SqlArg::I64(id),
        ];
        let sealed = super::sealed::seal_metainfo(key.as_ref(), metainfo)?;
        // Its files go by its metainfo's names until one is renamed.
        let paths = Arc::new(PathRows::of_stored(
            job_id,
            metainfo,
            &self.torrent_file_names(job_id)?,
            Path::new(files_dir.unwrap_or(storage_dir)),
        ));
        let i2p = on_i2p(trackers);
        let trackers = trackers.to_vec();
        let held = held.to_vec();
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, "set_torrent_metainfo", |tx| {
                let head = head.clone();
                let sealed = sealed.clone();
                let files = Arc::clone(&files);
                let paths = Arc::clone(&paths);
                let trackers = trackers.clone();
                let held = held.clone();
                let key = key.clone();
                let resume = resume.clone();
                let operator = operator.clone();
                Box::pin(async move {
                    hold_paths_tx(tx).await?;
                    if let Some(other) = leaving_tx(tx, id, &paths).await? {
                        return Ok(PathsWritten::Leaving(other));
                    }
                    let changed = tx
                        .execute(
                            "UPDATE torrents SET infohash_v1 = {}, infohash_v2 = {}, name = {},
                                     private = {}, storage_dir = {}, files_dir = {}, held_set = {}, adopted = {},
                                     title_key = {}, title_key_bare = {}
                              WHERE job_id = {}",
                            &head,
                        )
                        .await?;
                    if changed == 0 {
                        return Ok(PathsWritten::NoTorrent);
                    }
                    tx.execute(
                        "INSERT INTO torrent_metainfo (job_id, metainfo) VALUES ({}, {}) \
                         ON CONFLICT (job_id) DO UPDATE SET metainfo = excluded.metainfo",
                        &[SqlArg::I64(id), SqlArg::Bytes(sealed)],
                    )
                    .await?;
                    super::file_index::replace_tx(tx, id, &files).await?;
                    replace_tx(tx, id, &paths).await?;
                    tx.execute(
                        "DELETE FROM torrent_trackers WHERE job_id = {}",
                        &[SqlArg::I64(id)],
                    )
                    .await?;
                    insert_trackers(tx, id, &trackers, key.as_ref()).await?;
                    if i2p {
                        mark_i2p_tx(tx, &[id], false).await?;
                    }
                    tx.execute(
                        "DELETE FROM torrent_held_paths WHERE job_id = {}",
                        &[SqlArg::I64(id)],
                    )
                    .await?;
                    insert_held_tx(tx, id, &held).await?;
                    // The web seeds it held before are in the metainfo now,
                    // the operator's known as theirs.
                    tx.execute(
                        "DELETE FROM torrent_pending_web_seeds WHERE job_id = {}",
                        &[SqlArg::I64(id)],
                    )
                    .await?;
                    replace_operator_web_seeds(tx, id, &operator, key.as_ref()).await?;
                    if let Some(peers) = &resume {
                        super::saved_peers::write_peers(&mut tx.conn(), std::slice::from_ref(peers))
                            .await?;
                    }
                    Ok(PathsWritten::Written)
                })
            })
            .await
        })
    }

    // The torrent's metainfo as `metainfo`, sealed as kept and written over
    // its row by key, and the web seeds of it the operator named as
    // `operator_web_seeds`, in one transaction. False for no such torrent.
    fn set_torrent_metainfo_bytes(
        &self,
        job_id: JobId,
        metainfo: &[u8],
        operator_web_seeds: &[String],
    ) -> Result<bool, StateError> {
        let id = stored(job_id.0)?;
        let key = self.borrow().encryption_key().cloned();
        let sealed = super::sealed::seal_metainfo(key.as_ref(), metainfo)?;
        let operator = operator_web_seeds.to_vec();
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, "set_torrent_metainfo_bytes", |tx| {
                let sealed = sealed.clone();
                let operator = operator.clone();
                let key = key.clone();
                Box::pin(async move {
                    let changed = tx
                        .execute(
                            "UPDATE torrent_metainfo SET metainfo = {} WHERE job_id = {}",
                            &[SqlArg::Bytes(sealed), SqlArg::I64(id)],
                        )
                        .await?;
                    if changed == 0 {
                        return Ok(false);
                    }
                    replace_operator_web_seeds(tx, id, &operator, key.as_ref()).await?;
                    Ok(true)
                })
            })
            .await
        })
    }

    // The directory a torrent's files now live under. What it holds is
    // marked to be written again in the same transaction, so a crash before
    // that write leaves the next start to write it (`held_set`), and the
    // paths of its files are written with it. Returns whether the torrent
    // exists.
    fn set_torrent_storage_dir(&self, job_id: JobId, dir: &str) -> Result<bool, StateError> {
        self.record_torrent_dir_move(job_id, dir, Carried::Renamed)
    }

    // `set_torrent_storage_dir` for a torrent with no file on disk whose
    // directory becomes one another torrent's files are in, `adopted` of
    // them its own from now on too, none when what was there before it is
    // not known. Nothing is written while one of them is about to be
    // deleted.
    fn take_up_torrent_dir(
        &self,
        job_id: JobId,
        dir: &str,
        adopted: Option<&super::model::Adopted>,
    ) -> Result<PathsWritten, StateError> {
        let id = stored(job_id.0)?;
        let paths = Arc::new(self.path_rows_after(job_id, PathChange::StorageDir(dir))?);
        let adopted = adopted.map(adopted_text).transpose()?.flatten();
        let args = [
            SqlArg::Text(dir.to_owned()),
            SqlArg::OptText(adopted),
            SqlArg::I64(id),
        ];
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, "take_up_torrent_dir", |tx| {
                let args = args.clone();
                let paths = Arc::clone(&paths);
                Box::pin(async move {
                    hold_paths_tx(tx).await?;
                    if let Some(other) = leaving_tx(tx, id, &paths).await? {
                        return Ok(PathsWritten::Leaving(other));
                    }
                    let changed = tx
                        .execute(
                            "UPDATE torrents SET storage_dir = {}, adopted = {}, held_set = FALSE \
                              WHERE job_id = {}",
                            &args,
                        )
                        .await?;
                    if changed == 0 {
                        return Ok(PathsWritten::NoTorrent);
                    }
                    replace_tx(tx, id, &paths).await?;
                    Ok(PathsWritten::Written)
                })
            })
            .await
        })
    }

    // `set_torrent_storage_dir` for a torrent whose directory a move took
    // there: files that were hard links and were copied on the way are links
    // no longer, in the same transaction.
    fn record_torrent_dir_move(
        &self,
        job_id: JobId,
        dir: &str,
        carried: Carried,
    ) -> Result<bool, StateError> {
        let id = stored(job_id.0)?;
        let paths = Arc::new(self.path_rows_after(job_id, PathChange::StorageDir(dir))?);
        let dir = dir.to_owned();
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, "record_torrent_dir_move", |tx| {
                let dir = dir.clone();
                let paths = Arc::clone(&paths);
                Box::pin(async move {
                    hold_paths_tx(tx).await?;
                    let changed = tx
                        .execute(
                            "UPDATE torrents SET storage_dir = {}, held_set = FALSE \
                              WHERE job_id = {}",
                            &[SqlArg::Text(dir), SqlArg::I64(id)],
                        )
                        .await?;
                    if changed == 0 {
                        return Ok(false);
                    }
                    carried_tx(tx, id, carried).await?;
                    replace_tx(tx, id, &paths).await?;
                    Ok(true)
                })
            })
            .await
        })
    }

    // The torrent's own upload and download limits in bytes per second:
    // `None` keeps a limit as it is, `Some(None)` is unlimited and zero
    // closed. Returns whether the torrent exists.
    fn set_torrent_rate_limits(
        &self,
        job_id: JobId,
        upload: Option<Option<u64>>,
        download: Option<Option<u64>>,
    ) -> Result<bool, StateError> {
        let mut args = Vec::new();
        for limit in [upload, download] {
            args.push(SqlArg::I64(i64::from(limit.is_some())));
            args.push(SqlArg::OptI64(limit.flatten().map(stored).transpose()?));
        }
        args.push(SqlArg::I64(stored(job_id.0)?));
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking(async move {
            let changed = SqlRuntime::execute(
                datastore.write_exec(),
                "UPDATE torrents SET \
                 upload_limit = CASE WHEN {} = 1 THEN {} ELSE upload_limit END, \
                 download_limit = CASE WHEN {} = 1 THEN {} ELSE download_limit END \
                 WHERE job_id = {}",
                &args,
            )
            .await?;
            Ok(changed > 0)
        })
    }

    // The operator's level for every file of a torrent, in the metainfo's
    // order, written whole. Returns whether the torrent exists.
    fn set_torrent_file_priorities(
        &self,
        job_id: JobId,
        levels: &[FilePriority],
    ) -> Result<bool, StateError> {
        let args = vec![
            SqlArg::OptText(file_priorities_str(levels)),
            SqlArg::I64(stored(job_id.0)?),
        ];
        self.set_torrent_column("file_priorities", args)
    }

    // Whether the torrent fetches its pieces in order. Returns whether the
    // torrent exists.
    fn set_torrent_sequential(&self, job_id: JobId, on: bool) -> Result<bool, StateError> {
        let args = vec![SqlArg::Bool(on), SqlArg::I64(stored(job_id.0)?)];
        self.set_torrent_column("sequential", args)
    }

    // Whether each of the torrent's files has its first and last pieces
    // fetched first. Returns whether the torrent exists.
    fn set_torrent_first_last_piece_first(
        &self,
        job_id: JobId,
        on: bool,
    ) -> Result<bool, StateError> {
        let args = vec![SqlArg::Bool(on), SqlArg::I64(stored(job_id.0)?)];
        self.set_torrent_column("first_last_piece_first", args)
    }

    // Whether the torrent is set to super-seed. Returns whether the torrent
    // exists.
    fn set_torrent_super_seeding(&self, job_id: JobId, on: bool) -> Result<bool, StateError> {
        let args = vec![SqlArg::Bool(on), SqlArg::I64(stored(job_id.0)?)];
        self.set_torrent_column("super_seeding", args)
    }

    // The torrents are on I2P from now, for good: the mark is set where it
    // is not, in bind-limit chunks in one transaction, and never cleared.
    // Nothing is written for no torrents.
    fn mark_torrents_i2p(&self, job_ids: &[JobId]) -> Result<(), StateError> {
        if job_ids.is_empty() {
            return Ok(());
        }
        let datastore = self.borrow().datastore();
        let ids = job_ids
            .iter()
            .map(|id| stored(id.0))
            .collect::<Result<Vec<_>, _>>()?;
        let ids = std::sync::Arc::new(ids);
        self.borrow().run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, "mark_torrents_i2p", |tx| {
                let ids = std::sync::Arc::clone(&ids);
                Box::pin(async move { mark_i2p_tx(tx, &ids, false).await.map(|_| ()) })
            })
            .await
        })
    }

    // Where the torrent's files sit when not in its storage directory,
    // what it holds marked to be written again as `set_torrent_storage_dir`
    // marks it.
    fn set_torrent_files_dir(&self, job_id: JobId, dir: Option<&str>) -> Result<bool, StateError> {
        let id = stored(job_id.0)?;
        let paths = Arc::new(self.path_rows_after(job_id, PathChange::FilesDir(dir))?);
        let args = vec![SqlArg::OptText(dir.map(str::to_owned)), SqlArg::I64(id)];
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, "set_torrent_files_dir", |tx| {
                let args = args.clone();
                let paths = Arc::clone(&paths);
                Box::pin(async move {
                    hold_paths_tx(tx).await?;
                    let changed = tx
                        .execute(
                            "UPDATE torrents SET files_dir = {}, held_set = FALSE WHERE job_id = {}",
                            &args,
                        )
                        .await?;
                    if changed == 0 {
                        return Ok(false);
                    }
                    replace_tx(tx, id, &paths).await?;
                    Ok(true)
                })
            })
            .await
        })
    }

    // The directory the torrent's files go under, as asked or as it moved.
    fn set_torrent_save_path(&self, job_id: JobId, dir: Option<&str>) -> Result<bool, StateError> {
        let args = vec![
            SqlArg::OptText(dir.map(str::to_owned)),
            SqlArg::I64(stored(job_id.0)?),
        ];
        self.set_torrent_column("save_path", args)
    }

    // The torrent's session left seed mode: from here its pieces are what
    // its job has, and none needs the check it passed in seed mode kept.
    fn clear_torrent_seed_mode(&self, job_id: JobId) -> Result<bool, StateError> {
        let args = vec![SqlArg::Bool(false), SqlArg::I64(stored(job_id.0)?)];
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking(async move {
            let changed = SqlRuntime::execute(
                datastore.write_exec(),
                "UPDATE torrents SET seed_mode = {}, seed_verified = NULL WHERE job_id = {}",
                &args,
            )
            .await?;
            Ok(changed > 0)
        })
    }

    // The pieces that passed their check in seed mode, a bitfield as the
    // wire's: the first piece the high bit of the first byte (libtorrent's
    // `verified_pieces` in resume data).
    fn set_torrent_seed_verified(&self, job_id: JobId, pieces: &[u8]) -> Result<bool, StateError> {
        let args = vec![
            SqlArg::OptBytes(Some(pieces.to_vec())),
            SqlArg::I64(stored(job_id.0)?),
        ];
        self.set_torrent_column("seed_verified", args)
    }

    // The pieces [`Self::set_torrent_seed_verified`] last kept; None when it
    // kept none.
    fn torrent_seed_verified(&self, job_id: JobId) -> Result<Option<Vec<u8>>, StateError> {
        self.torrent_read();
        let id = stored(job_id.0)?;
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            let row = SqlRuntime::fetch_optional(
                datastore.read_exec(),
                "SELECT seed_verified FROM torrents WHERE job_id = {}",
                &[SqlArg::I64(id)],
            )
            .await?;
            Ok(row
                .map(|row| row.opt_bytes("seed_verified"))
                .transpose()?
                .flatten())
        })
    }

    // The pool member the torrent is pinned to, or none.
    fn set_torrent_pool_member(
        &self,
        job_id: JobId,
        member: Option<u32>,
    ) -> Result<bool, StateError> {
        let args = vec![
            SqlArg::OptI64(member.map(i64::from)),
            SqlArg::I64(stored(job_id.0)?),
        ];
        self.set_torrent_column("pool_member", args)
    }

    // Publish one reconciliation pass together, including marks discovered
    // just before a move. A pin can clear, an I2P mark only ever sets.
    fn set_torrent_route_pins(
        &self,
        pins: &[(JobId, Option<u32>)],
        i2p: &[JobId],
    ) -> Result<(), StateError> {
        if pins.is_empty() && i2p.is_empty() {
            return Ok(());
        }
        let pins = pins
            .iter()
            .map(|&(id, member)| Ok((stored(id.0)?, SqlArg::OptI64(member.map(i64::from)))))
            .collect::<Result<Vec<_>, StateError>>()?;
        let marks = i2p
            .iter()
            .map(|id| Ok((stored(id.0)?, SqlArg::Bool(true))))
            .collect::<Result<Vec<_>, StateError>>()?;
        let columns = std::sync::Arc::new((pins, marks));
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, "set_torrent_route_pins", |tx| {
                let columns = std::sync::Arc::clone(&columns);
                Box::pin(async move {
                    update_column_tx(tx, "pool_member", &columns.0).await?;
                    update_column_tx(tx, "i2p", &columns.1).await
                })
            })
            .await
        })
    }

    // The torrent moved where it was to move once complete, or will not.
    fn clear_torrent_move_to(&self, job_id: JobId) -> Result<bool, StateError> {
        let args = vec![SqlArg::OptText(None), SqlArg::I64(stored(job_id.0)?)];
        self.set_torrent_column("move_to", args)
    }

    // Where each torrent stands in the download queue, in one transaction.
    fn set_torrent_queue_positions(&self, positions: &[(JobId, i64)]) -> Result<(), StateError> {
        if positions.is_empty() {
            return Ok(());
        }
        let rows = positions
            .iter()
            .map(|&(job_id, position)| Ok((stored(job_id.0)?, SqlArg::I64(position))))
            .collect::<Result<Vec<_>, StateError>>()?;
        let rows = std::sync::Arc::new(rows);
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, "set_torrent_queue_positions", |tx| {
                let rows = std::sync::Arc::clone(&rows);
                Box::pin(async move { update_column_tx(tx, "queue_position", &rows).await })
            })
            .await
        })
    }

    // The peers and bans a torrent last saved; none when it saved none or
    // is not a torrent.
    fn torrent_peers(&self, job_id: JobId) -> Result<ResumePeers, StateError> {
        Ok(self.torrent_saved_peers(job_id)?.0)
    }

    // The peers and bans a torrent last saved, with what the database
    // holds of them as its next save reckons from.
    fn torrent_saved_peers(&self, job_id: JobId) -> Result<(ResumePeers, PeersSaved), StateError> {
        self.torrent_read();
        let id = stored(job_id.0)?;
        let datastore = self.borrow().datastore();
        let mut saved = self.borrow().run_sql_blocking_read(async move {
            super::saved_peers::peers_among(&datastore, "{}", &[SqlArg::I64(id)]).await
        })?;
        Ok(saved.remove(&id).unwrap_or_default())
    }
}

// A move of a torrent's placed files, as its rows take it.
#[derive(Clone, Copy, Debug, Default)]
pub struct FilesMove<'a> {
    // The folder its files are in from now on, and its save path.
    pub to: &'a str,
    // The files unpacking placed, under the names the move left them at.
    pub outputs: &'a [String],
    // What was there before the torrent, with the files the move found at
    // `to` and kept; None when it is not known.
    pub adopted: Option<&'a super::model::Adopted>,
    // What the torrent holds from now on, in place of what it held.
    pub held: &'a [String],
    // The mark the saved pieces carry from then (`set_torrent_made`): set
    // when the move kept a file at `to`, so a start that comes before those
    // pieces are forgotten checks them all.
    pub checking: bool,
    pub carried: Carried,
}

// What is written with a torrent's row as it is added.
#[derive(Clone, Copy, Debug, Default)]
pub struct BeginsWith<'a> {
    // The peers and bans it has from its add.
    pub peers: Option<&'a ResumePeers>,
    // A magnet's web seeds before its metainfo.
    pub pending: &'a [PendingWebSeed],
    // The names its files have on disk, where the metainfo has others.
    pub renamed: Option<&'a super::model::Renamed>,
    // The item it is added for, which the add decides.
    pub snatch: Option<super::snatches::SnatchMade>,
}

pub trait TorrentsPersistenceInsertPlacedTorrentInternalQueries {
    fn insert_placed_torrent(
        &self,
        torrent: &TorrentRecord,
        trackers: &[TrackerEntry],
        adopted: &super::model::Adopted,
        held: Option<&[String]>,
        with: BeginsWith<'_>,
    ) -> Result<Commit<TorrentInsert>, StateError>;
    fn write_torrent_seed_modes(&self, writes: TorrentSeedWrites) -> Result<(), StateError>;
    fn update_torrent_intents(&self, groups: &[(KeptIntent, &[JobId])]) -> Result<(), StateError>;
    fn save_torrent_checkpoints(
        &self,
        checkpoints: Vec<TorrentCheckpoint>,
    ) -> Result<u64, StateError>;
    fn torrent_file_stamps(&self, job_id: JobId) -> Result<HashMap<u32, i64>, StateError>;
    fn torrent_pieces(&self, job_id: JobId) -> Result<Option<Kept>, StateError>;
    fn finish_torrent_unpack(
        &self,
        job_id: JobId,
        outputs: &[String],
        dropped: &[String],
        held: &[String],
        end: &UnpackEnd,
    ) -> Result<(), StateError>;
    fn set_torrent_made(
        &self,
        job_id: JobId,
        outputs: &[String],
        adopted: Option<&super::model::Adopted>,
        checking: bool,
    ) -> Result<bool, StateError>;
    fn record_torrent_files_move(
        &self,
        job_id: JobId,
        moved: FilesMove<'_>,
    ) -> Result<(), StateError>;
    fn record_torrent_rename(
        &self,
        job_id: JobId,
        names: &[(u32, Option<String>)],
        adopted: Option<&super::model::Adopted>,
        held: &[String],
    ) -> Result<PathsWritten, StateError>;
    fn torrent_file_names(&self, job_id: JobId) -> Result<super::model::Renamed, StateError>;
    fn set_torrent_custom_name(
        &self,
        job_id: JobId,
        name: Option<&str>,
    ) -> Result<bool, StateError>;
    fn torrent_outputs(&self, job_id: JobId) -> Result<Vec<String>, StateError>;
    fn torrent_outputs_page(
        &self,
        job_id: JobId,
        offset: usize,
        limit: usize,
    ) -> Result<Vec<String>, StateError>;
    #[cfg(any(test, feature = "test-support"))]
    fn set_torrent_adopted(
        &self,
        job_id: JobId,
        adopted: &super::model::Adopted,
    ) -> Result<bool, StateError>;
    #[cfg(any(test, feature = "test-support"))]
    fn forget_torrent_adopted(&self, job_id: JobId) -> Result<bool, StateError>;
    fn torrent_adopted(&self, job_id: JobId) -> Result<Option<super::model::Adopted>, StateError>;
    fn torrents_made(&self, job_ids: &[JobId]) -> HashMap<JobId, MadeRead>;
    fn set_torrents_trackers(
        &self,
        edits: Vec<TrackerEdit>,
    ) -> Result<Commit<TrackerBatch>, StateError>;
    fn tracker_mark_after_commit(&self, id: i64) -> Result<Option<bool>, StateError>;
    fn set_torrents_unpack_in_force(&self, unpacks: &[(JobId, bool)]) -> Result<(), StateError>;
    fn clear_torrents_completed(&self, job_ids: &[JobId]) -> Result<(), StateError>;
    fn set_torrent_categories_and_forced(
        &self,
        categories: &[(JobId, Option<u32>)],
        forced: &[(JobId, bool)],
    ) -> Result<(), StateError>;
    fn set_torrent_settings(&self, rows: &TorrentSettingRows) -> Result<(), StateError>;
}

// What `adopted` is changed to, by the torrents a removed one leaves files
// to.
pub(super) trait TorrentsPersistenceHandOverInternalQueries {
    fn hand_over_files(
        &self,
        job_ids: &[JobId],
        taking: impl Fn(JobId, super::model::Adopted) -> super::model::Adopted,
    ) -> Result<(), StateError>;
}

impl<T: TorrentDatabase> TorrentsPersistenceHandOverInternalQueries for T {
    // Each torrent's record of what was there before it, made what `taking`
    // makes of it: one read and one write for them all. A row that changed
    // between the two, as by the end of a move, keeps the change, and one
    // that never kept what was there still does not know it.
    fn hand_over_files(
        &self,
        job_ids: &[JobId],
        taking: impl Fn(JobId, super::model::Adopted) -> super::model::Adopted,
    ) -> Result<(), StateError> {
        let ids = job_ids
            .iter()
            .map(|job_id| stored(job_id.0))
            .collect::<Result<Vec<_>, _>>()?;
        let datastore = self.borrow().datastore();
        let kept = self.borrow().run_sql_blocking_read(async move {
            let mut kept = Vec::with_capacity(ids.len());
            for ids in ids.chunks(max_rows_for_engine(datastore.engine(), 1)) {
                let among = vec!["{}"; ids.len()].join(", ");
                let args: Vec<_> = ids.iter().copied().map(SqlArg::I64).collect();
                let rows = SqlRuntime::fetch_all(
                    datastore.read_exec(),
                    &format!("SELECT job_id, adopted FROM torrents WHERE job_id IN ({among})"),
                    &args,
                )
                .await?;
                for row in &rows {
                    if let Some(adopted) = row.opt_text("adopted")? {
                        kept.push((row.i64("job_id")?, adopted));
                    }
                }
            }
            Ok::<_, StateError>(kept)
        })?;
        let mut changes = Vec::with_capacity(kept.len());
        for (id, before) in kept {
            let adopted = serde_json::from_str(&before)
                .map_err(|error| StateError::Database(error.to_string()))?;
            let after = taking(JobId(id as u64), adopted);
            if let Some(after) = adopted_text(&after)?
                && after != before
            {
                changes.push((id, vec![SqlArg::Text(before), SqlArg::Text(after)]));
            }
        }
        if changes.is_empty() {
            return Ok(());
        }
        let changes = Arc::new(changes);
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, "hand_over_torrent_files", |tx| {
                let changes = Arc::clone(&changes);
                Box::pin(async move {
                    update_by_job_tx(
                        tx,
                        "torrents",
                        &[("adopted", "CASE WHEN adopted = {} THEN {} ELSE adopted END")],
                        &changes,
                        |(_, texts)| {
                            texts
                                .iter()
                                .map(|text| match text {
                                    SqlArg::Text(text) => text.len(),
                                    _ => 0,
                                })
                                .sum()
                        },
                    )
                    .await
                    .map(drop)
                })
            })
            .await
        })
    }
}

// A torrent's files moved: hard links that were copied, or files shared in
// place, are another's no longer.
async fn carried_tx(tx: &mut SqlTx<'_>, id: i64, carried: Carried) -> Result<(), StateError> {
    match carried {
        Carried::Renamed => Ok(()),
        Carried::Copied => tx
            .execute(
                "UPDATE torrent_cross_seeds SET link_kind = {} \
                  WHERE job_id = {} AND link_kind IN ({}, {})",
                &[
                    SqlArg::Text(LinkKind::Copied.code().to_owned()),
                    SqlArg::I64(id),
                    SqlArg::Text(LinkKind::HardLinked.code().to_owned()),
                    SqlArg::Text(LinkKind::InPlace.code().to_owned()),
                ],
            )
            .await
            .map(drop),
    }
}

// The source, link, origin and linked files of a torrent placed from
// another's files, as its row takes them. Only what this build knows is written.
fn cross_seed_args(placed: &super::model::CrossSeed) -> Result<[SqlArg; 5], StateError> {
    let (Some(link), Some(origin)) = (placed.link, placed.origin) else {
        return Err(StateError::Database(
            "a torrent placed from another's files needs its link and its origin".to_string(),
        ));
    };
    Ok([
        SqlArg::OptI64(placed.source.map(|source| stored(source.0)).transpose()?),
        SqlArg::Text(link.code().to_string()),
        SqlArg::Text(origin.code().to_string()),
        SqlArg::OptI64(placed.origin_id.map(i64::from)),
        SqlArg::OptBytes(placed.linked_files.as_ref().map(|files| files.encode())),
    ])
}

impl<T: TorrentDatabase> TorrentsPersistenceInsertPlacedTorrentInternalQueries for T {
    // [`Self::insert_torrent`], with what was already on disk where its
    // files go, in the same transaction. A caller that is told its commit is
    // unknown reads whether the torrent is there, and takes a torrent that is
    // not for one that may yet be.
    fn insert_placed_torrent(
        &self,
        torrent: &TorrentRecord,
        trackers: &[TrackerEntry],
        adopted: &super::model::Adopted,
        held: Option<&[String]>,
        with: BeginsWith<'_>,
    ) -> Result<Commit<TorrentInsert>, StateError> {
        let BeginsWith {
            peers,
            pending,
            renamed,
            snatch,
        } = with;
        let none = super::model::Renamed::new();
        let renamed = renamed.unwrap_or(&none);
        let named: Arc<Vec<(i64, String)>> = Arc::new(
            renamed
                .iter()
                .map(|(file, name)| (i64::from(*file), name.clone()))
                .collect(),
        );
        check_pending_web_seeds(pending)?;
        let pending = pending.to_vec();
        let adopted = adopted_text(adopted)?;
        // What it holds, or, not known, its whole folder as spelled, until
        // its rows are written.
        let held_set = held.is_some();
        let held: Vec<String> = match held {
            Some(held) => held.to_vec(),
            None => torrent
                .files_dir
                .clone()
                .or_else(|| torrent.storage_dir.clone())
                .into_iter()
                .collect(),
        };
        let infohashes = torrent.infohashes();
        if infohashes.is_empty() {
            return Err(StateError::Database(
                "a torrent needs a v1 or a v2 infohash".to_string(),
            ));
        }
        let mut hashes = weaver_torrent::core::hash_id::InfoHashes { v1: None, v2: None };
        for infohash in &infohashes {
            match infohash {
                super::model::Infohash::V1(hash) => {
                    hashes.v1 = Some(weaver_torrent::core::Id20::new(*hash))
                }
                super::model::Infohash::V2(hash) => {
                    hashes.v2 = Some(weaver_torrent::core::Id32::new(*hash))
                }
            }
        }
        let job_id = torrent.job_id;
        let key = self.borrow().encryption_key().cloned();
        let torrent_args = torrent_args(torrent)?;
        let files = Arc::new(
            torrent
                .metainfo
                .as_deref()
                .map_or_else(FileRows::default, |metainfo| {
                    FileRows::of_stored(job_id, metainfo)
                }),
        );
        let name = torrent.name.clone();
        let base = torrent
            .files_dir
            .as_deref()
            .or(torrent.storage_dir.as_deref());
        let paths = Arc::new(match (torrent.metainfo.as_deref(), base) {
            (Some(metainfo), Some(base)) => {
                PathRows::of_stored(job_id, metainfo, renamed, Path::new(base))
            }
            (None, _) | (_, None) => PathRows::default(),
        });
        // Sealed: its announce list carries a private tracker's passkey.
        let metainfo = torrent
            .metainfo
            .as_deref()
            .map(|metainfo| super::sealed::seal_metainfo(key.as_ref(), metainfo))
            .transpose()?;
        let id = stored(job_id.0)?;
        let trackers = trackers.to_vec();
        // A new torrent holds nothing: its peers and bans are all new, as
        // `PeersSaved::written` holds them after.
        let peers = peers
            .map(|peers| {
                PeersSaved::default()
                    .delta(id, peers)
                    .map(|(delta, _)| delta)
            })
            .transpose()?;
        let attributes = torrent.metadata.clone();
        let cross_seed = torrent
            .cross_seed
            .as_ref()
            .map(cross_seed_args)
            .transpose()?;
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking(async move {
            SqlRuntime::run_observed_transaction(&datastore, "insert_torrent", |tx| {
                let cross_seed = cross_seed.clone();
                let attributes = attributes.clone();
                let infohashes = infohashes.clone();
                let torrent_args = torrent_args.clone();
                let name = name.clone();
                let trackers = trackers.clone();
                let adopted = adopted.clone();
                let held = held.clone();
                let key = key.clone();
                let metainfo = metainfo.clone();
                let files = Arc::clone(&files);
                let paths = Arc::clone(&paths);
                let named = Arc::clone(&named);
                let peers = peers.clone();
                let pending = pending.clone();
                Box::pin(async move {
                    hold_paths_tx(tx).await?;
                    if let Some(existing) = torrent_by_infohash_tx(tx, &infohashes).await? {
                        return Ok(TorrentInsert::Duplicate(existing));
                    }
                    if let Some(other) = leaving_tx(tx, id, &paths).await? {
                        return Ok(TorrentInsert::FilesLeaving(other));
                    }
                    // One placeholder per value: the column list and the
                    // values are both TORRENT_COLUMNS' order.
                    let values = vec!["{}"; torrent_args.len()].join(", ");
                    tx.execute(
                        &format!("INSERT INTO torrents ({TORRENT_COLUMNS}) VALUES ({values})"),
                        &torrent_args,
                    )
                    .await?;
                    super::title_key::write_tx(tx, &[(id, &name, files.only())]).await?;
                    weaver_server_jobs::jobs::attribute_store::insert(tx, id, &attributes).await?;
                    if let Some(metainfo) = metainfo {
                        tx.execute(
                            "INSERT INTO torrent_metainfo (job_id, metainfo) VALUES ({}, {})",
                            &[SqlArg::I64(id), SqlArg::Bytes(metainfo)],
                        )
                        .await?;
                    }
                    super::file_index::insert_tx(tx, &[(id, &files)]).await?;
                    super::file_paths::insert_tx(tx, &[(id, &paths)]).await?;
                    save_file_names(tx, id, &named, &[]).await?;
                    if let Some([source, link, origin, origin_id, linked_files]) = cross_seed {
                        // A source removed since its files were linked is no
                        // row to point at.
                        tx.execute(
                            "INSERT INTO torrent_cross_seeds \
                                    (job_id, source_job_id, link_kind, origin, origin_id, \
                                     linked_files) \
                             VALUES ({}, (SELECT job_id FROM torrents WHERE job_id = {}), \
                                     {}, {}, {}, {})",
                            &[
                                SqlArg::I64(id),
                                source,
                                link,
                                origin,
                                origin_id,
                                linked_files,
                            ],
                        )
                        .await?;
                    }
                    if let Some(made) = snatch {
                        super::snatches::decide_tx(
                            tx,
                            &made.key,
                            made.decision,
                            Some(hashes),
                            Some(job_id),
                        )
                        .await?;
                    }
                    insert_trackers(tx, id, &trackers, key.as_ref()).await?;
                    insert_pending_web_seeds_tx(tx, id, &pending, key.as_ref()).await?;
                    insert_held_tx(tx, id, &held).await?;
                    if held_set {
                        tx.execute(
                            "UPDATE torrents SET held_set = {} WHERE job_id = {}",
                            &[SqlArg::Bool(true), SqlArg::I64(id)],
                        )
                        .await?;
                    }
                    if let Some(adopted) = adopted.clone() {
                        tx.execute(
                            "UPDATE torrents SET adopted = {} WHERE job_id = {}",
                            &[SqlArg::Text(adopted), SqlArg::I64(id)],
                        )
                        .await?;
                    }
                    tx.execute(
                        "INSERT INTO torrent_counters (job_id) VALUES ({})",
                        &[SqlArg::I64(job_id.0 as i64)],
                    )
                    .await?;
                    if let Some(peers) = &peers {
                        super::saved_peers::write_peers(
                            &mut tx.conn(),
                            std::slice::from_ref(peers),
                        )
                        .await?;
                    }
                    Ok(TorrentInsert::Inserted)
                })
            })
            .await
        })
    }

    // Seed mode as a pass found it, in one transaction: the torrents that
    // left it, as `clear_torrent_seed_mode` writes one, the pieces each
    // still in it checked, as `set_torrent_seed_verified` writes one, and
    // super-seeding turned off, then on. Each
    // list goes in bind-limit chunks, one statement a chunk. The statements
    // are built once, the bitfields moved into them: a retry of the
    // transaction copies none.
    fn write_torrent_seed_modes(&self, writes: TorrentSeedWrites) -> Result<(), StateError> {
        use weaver_server_db::persistence::sql_runtime::max_rows_for_engine;

        if writes.is_empty() {
            return Ok(());
        }
        let datastore = self.borrow().datastore();
        let engine = datastore.engine();
        let mut statements: Vec<(String, Vec<SqlArg>)> = Vec::new();
        // One bind for the seed mode, then the ids.
        let rows = max_rows_for_engine(engine, 1).saturating_sub(1).max(1);
        for chunk in writes.left.chunks(rows) {
            let placeholders = vec!["{}"; chunk.len()].join(", ");
            let mut args = Vec::with_capacity(chunk.len() + 1);
            args.push(SqlArg::Bool(false));
            for job_id in chunk {
                args.push(SqlArg::I64(stored(job_id.0)?));
            }
            statements.push((
                format!(
                    "UPDATE torrents SET seed_mode = {{}}, seed_verified = NULL WHERE job_id IN ({placeholders})"
                ),
                args,
            ));
        }
        let super_seeding = [
            (false, &writes.super_seeding_off),
            (true, &writes.super_seeding_on),
        ];
        for chunk in super_seeding
            .iter()
            .flat_map(|(on, ids)| ids.chunks(rows).map(move |chunk| (*on, chunk)))
        {
            let (on, chunk) = chunk;
            let placeholders = vec!["{}"; chunk.len()].join(", ");
            let mut args = Vec::with_capacity(chunk.len() + 1);
            args.push(SqlArg::Bool(on));
            for job_id in chunk {
                args.push(SqlArg::I64(stored(job_id.0)?));
            }
            statements.push((
                format!(
                    "UPDATE torrents SET super_seeding = {{}} WHERE job_id IN ({placeholders})"
                ),
                args,
            ));
        }
        // Each row binds its id and bitfield in the CASE and its id in the
        // list.
        let rows = max_rows_for_engine(engine, 3);
        let mut verified = writes.verified.into_iter().peekable();
        while verified.peek().is_some() {
            let chunk: Vec<(i64, Vec<u8>)> = verified
                .by_ref()
                .take(rows)
                .map(|(job_id, pieces)| Ok((stored(job_id.0)?, pieces)))
                .collect::<Result<_, StateError>>()?;
            let ids: Vec<i64> = chunk.iter().map(|(id, _)| *id).collect();
            let mut args = Vec::with_capacity(chunk.len() * 3);
            for (id, pieces) in chunk {
                args.push(SqlArg::I64(id));
                args.push(SqlArg::OptBytes(Some(pieces)));
            }
            args.extend(ids.iter().copied().map(SqlArg::I64));
            let cases = vec!["WHEN {} THEN {}"; ids.len()].join(" ");
            let placeholders = vec!["{}"; ids.len()].join(", ");
            statements.push((
                format!(
                    "UPDATE torrents SET seed_verified = CASE job_id {cases} END WHERE job_id IN ({placeholders})"
                ),
                args,
            ));
        }
        let statements = std::sync::Arc::new(statements);
        self.borrow().run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, "write_torrent_seed_modes", |tx| {
                let statements = std::sync::Arc::clone(&statements);
                Box::pin(async move {
                    for (sql, args) in statements.iter() {
                        tx.execute(sql, args).await?;
                    }
                    Ok(())
                })
            })
            .await
        })
    }

    // Each group's kept intent for every torrent of its ids, and no other
    // column, in one transaction: one statement per bind-limit chunk of
    // each group's ids.
    fn update_torrent_intents(&self, groups: &[(KeptIntent, &[JobId])]) -> Result<(), StateError> {
        let groups = groups
            .iter()
            .filter(|(_, job_ids)| !job_ids.is_empty())
            .map(|(kept, job_ids)| {
                let ids = job_ids
                    .iter()
                    .map(|job_id| stored(job_id.0))
                    .collect::<Result<Vec<_>, StateError>>()?;
                Ok((kept.as_str(), ids))
            })
            .collect::<Result<Vec<_>, StateError>>()?;
        if groups.is_empty() {
            return Ok(());
        }
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, "update_torrent_intents", |tx| {
                let groups = groups.clone();
                Box::pin(async move {
                    // The intent takes one bind of each statement.
                    let rows = weaver_server_db::persistence::sql_runtime::max_rows_for_tx(tx, 1)
                        .saturating_sub(1)
                        .max(1);
                    for (state, ids) in &groups {
                        for chunk in ids.chunks(rows) {
                            let placeholders = vec!["{}"; chunk.len()].join(", ");
                            let mut args = vec![SqlArg::Text((*state).to_owned())];
                            args.extend(chunk.iter().copied().map(SqlArg::I64));
                            tx.execute(
                                &format!(
                                    "UPDATE torrents SET state = {{}} WHERE job_id IN ({placeholders})"
                                ),
                                &args,
                            )
                            .await?;
                        }
                    }
                    Ok(())
                })
            })
            .await
        })
    }

    // The checkpoints of `checkpoints`, each a torrent's, in one
    // transaction: a crash recovers the pieces, the times and the counters
    // of one moment for all of them, and a failure writes none. Each part is
    // written for every torrent that gives it in statements of many
    // torrents, chunked under the bind limit, never one a torrent. A file
    // with no usable time has its row removed, so the next start judges it
    // by its size alone. Returns the statements it took; none for nothing
    // to write. Each torrent appears once.
    fn save_torrent_checkpoints(
        &self,
        checkpoints: Vec<TorrentCheckpoint>,
    ) -> Result<u64, StateError> {
        let rows = CheckpointRows::of(checkpoints)?;
        if rows.is_empty() {
            return Ok(0);
        }
        let datastore = self.borrow().datastore();
        let rows = std::sync::Arc::new(rows);
        self.borrow().run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, "save_torrent_checkpoints", |tx| {
                let rows = std::sync::Arc::clone(&rows);
                Box::pin(async move { rows.write(tx).await })
            })
            .await
        })
    }

    // Each file's time as [`Self::save_torrent_checkpoints`] last took it,
    // by file, in one read by the table's key. A torrent's restore reads it
    // only when it kept pieces; it holds a row per file at most.
    fn torrent_file_stamps(&self, job_id: JobId) -> Result<HashMap<u32, i64>, StateError> {
        self.torrent_read();
        let id = stored(job_id.0)?;
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            let rows = SqlRuntime::fetch_all(
                datastore.read_exec(),
                "SELECT file, modified_ns FROM torrent_file_stamps WHERE job_id = {}",
                &[SqlArg::I64(id)],
            )
            .await?;
            let mut stamps = HashMap::with_capacity(rows.len());
            for row in &rows {
                // A row this build cannot place is no record: that file is
                // judged by its size.
                if let Ok(file) = u32::try_from(row.i64("file")?) {
                    stamps.insert(file, row.i64("modified_ns")?);
                }
            }
            Ok(stamps)
        })
    }

    // The pieces [`Self::save_torrent_checkpoints`] last kept; None when it
    // kept none.
    fn torrent_pieces(&self, job_id: JobId) -> Result<Option<Kept>, StateError> {
        self.torrent_read();
        let id = stored(job_id.0)?;
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            let row = SqlRuntime::fetch_optional(
                datastore.read_exec(),
                "SELECT pieces, pieces_checking FROM torrent_counters WHERE job_id = {}",
                &[SqlArg::I64(id)],
            )
            .await?;
            let Some(row) = row else { return Ok(None) };
            let Some(bits) = row.opt_bytes("pieces")? else {
                return Ok(None);
            };
            Ok(Some(Kept {
                bits,
                checking: row.bool("pieces_checking")?,
            }))
        })
    }

    // Unpacking is over, and its outputs are where they stay: the files it
    // placed beside the torrent's own are kept on its row, with those an
    // earlier unpacking kept there; `dropped`, the names kept that hold no
    // file, go from it; `held` joins what the torrent holds, so a history
    // archive leaves them; and its job's checkpoint goes. One transaction:
    // a restart finds the placing recorded whole or not at all. Run on the
    // torrent's own lane, so no write of the job's checkpoint queued before
    // it lands after.
    fn finish_torrent_unpack(
        &self,
        job_id: JobId,
        outputs: &[String],
        dropped: &[String],
        held: &[String],
        end: &UnpackEnd,
    ) -> Result<(), StateError> {
        let id = stored(job_id.0)?;
        let (outputs, dropped) = (outputs.to_vec(), dropped.to_vec());
        let held = held.to_vec();
        let mut args = unpack_end_args(end);
        args.push(SqlArg::I64(id));
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, "finish_torrent_unpack", |tx| {
                let (args, held) = (args.clone(), held.clone());
                let (outputs, dropped) = (outputs.clone(), dropped.clone());
                Box::pin(async move {
                    let changed = tx
                        .execute(
                            "UPDATE torrents SET unpack_over = {}, unpack_end = {}, \
                             unpack_why = {}, unpack_cause = {} WHERE job_id = {}",
                            &args,
                        )
                        .await?;
                    if changed > 0 {
                        drop_outputs_tx(tx, id, &dropped).await?;
                        add_outputs_tx(tx, id, &outputs).await?;
                    }
                    insert_held_tx(tx, id, &held).await?;
                    for table in weaver_server_base::jobs::graph_checkpoint::TABLES {
                        tx.execute(
                            &format!("DELETE FROM {table} WHERE job_id = {{}}"),
                            &[SqlArg::I64(id)],
                        )
                        .await?;
                    }
                    Ok(())
                })
            })
            .await
        })
    }

    // What a torrent's row says the torrent made, written whole in one
    // statement: `outputs`, the files unpacking placed, and `adopted`, what
    // was there before the torrent (None for not known). A move of its
    // placed files writes it before any file moves, to no output and every
    // file adopted, so a move that stops midway leaves a row that names no
    // file as the torrent's to delete; and again when a move fails, with
    // what the move left as it was. False when the torrent has no row.
    //
    // `checking` is written with it, in the same transaction, as the mark
    // the saved pieces carry (`Kept::checking`): while it is set the next
    // start trusts none of them and checks every piece. The write before a
    // move sets it, so a run that ends mid-move never vouches, at its next
    // start, for a file the move left at one of the torrent's names; the
    // write after a failed move says what the store vouches for then.
    fn set_torrent_made(
        &self,
        job_id: JobId,
        outputs: &[String],
        adopted: Option<&super::model::Adopted>,
        checking: bool,
    ) -> Result<bool, StateError> {
        let id = stored(job_id.0)?;
        let outputs = outputs.to_vec();
        let adopted = adopted.map(adopted_text).transpose()?.flatten();
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, "set_torrent_made", |tx| {
                let (outputs, adopted) = (outputs.clone(), adopted.clone());
                Box::pin(async move {
                    let changed = tx
                        .execute(
                            "UPDATE torrents SET adopted = {} WHERE job_id = {}",
                            &[SqlArg::OptText(adopted), SqlArg::I64(id)],
                        )
                        .await?;
                    if changed > 0 {
                        replace_outputs_tx(tx, id, &outputs).await?;
                    }
                    tx.execute(
                        "UPDATE torrent_counters SET pieces_checking = {} WHERE job_id = {}",
                        &[SqlArg::Bool(checking), SqlArg::I64(id)],
                    )
                    .await?;
                    Ok(changed > 0)
                })
            })
            .await
        })
    }

    // A move of a torrent's placed files, recorded whole. One transaction,
    // so a restart never finds the new folder beside the names of the old
    // one.
    fn record_torrent_files_move(
        &self,
        job_id: JobId,
        moved: FilesMove<'_>,
    ) -> Result<(), StateError> {
        let FilesMove {
            to,
            outputs,
            adopted,
            held,
            checking,
            carried,
        } = moved;
        let id = stored(job_id.0)?;
        let paths = Arc::new(self.path_rows_after(job_id, PathChange::FilesDir(Some(to)))?);
        let to = to.to_owned();
        let outputs = outputs.to_vec();
        let adopted = adopted.map(adopted_text).transpose()?.flatten();
        let held = held.to_vec();
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, "record_torrent_files_move", |tx| {
                let (to, outputs, adopted, held) =
                    (to.clone(), outputs.clone(), adopted.clone(), held.clone());
                let paths = Arc::clone(&paths);
                Box::pin(async move {
                    hold_paths_tx(tx).await?;
                    let changed = tx
                        .execute(
                            "UPDATE torrents SET files_dir = {}, save_path = {}, \
                             adopted = {}, held_set = {} WHERE job_id = {}",
                            &[
                                SqlArg::OptText(Some(to.clone())),
                                SqlArg::OptText(Some(to)),
                                SqlArg::OptText(adopted),
                                SqlArg::Bool(true),
                                SqlArg::I64(id),
                            ],
                        )
                        .await?;
                    if changed == 0 {
                        return Err(StateError::Database(
                            "the torrent has no row to record its move on".to_owned(),
                        ));
                    }
                    carried_tx(tx, id, carried).await?;
                    replace_tx(tx, id, &paths).await?;
                    replace_outputs_tx(tx, id, &outputs).await?;
                    tx.execute(
                        "UPDATE torrent_counters SET pieces_checking = {} WHERE job_id = {}",
                        &[SqlArg::Bool(checking), SqlArg::I64(id)],
                    )
                    .await?;
                    tx.execute(
                        "DELETE FROM torrent_held_paths WHERE job_id = {}",
                        &[SqlArg::I64(id)],
                    )
                    .await?;
                    insert_held_tx(tx, id, &held).await?;
                    Ok(())
                })
            })
            .await
        })
    }

    // A rename of a torrent's files, recorded whole: each of `names` is a
    // file's index with the name it goes by from now, None for the name its
    // metainfo gives it; `adopted` is what was there before the torrent
    // with the folders the rename found on the way to a new name, None
    // when it is not known; and `held` is what the torrent holds from now
    // on, in place of what it held. One transaction, so a restart never
    // finds a file's new name beside the paths of its old one. Nothing is
    // written while a file named is one a torrent on its way out is about
    // to delete.
    fn record_torrent_rename(
        &self,
        job_id: JobId,
        names: &[(u32, Option<String>)],
        adopted: Option<&super::model::Adopted>,
        held: &[String],
    ) -> Result<PathsWritten, StateError> {
        let id = stored(job_id.0)?;
        let paths = Arc::new(self.path_rows_after(job_id, PathChange::Names(names))?);
        // Those that did not move may be a leaving torrent's too: it saw
        // this one lists them, and leaves them.
        let named_paths = Arc::new(paths.only(names));
        let named: Vec<(i64, String)> = names
            .iter()
            .filter_map(|(file, name)| Some((i64::from(*file), name.clone()?)))
            .collect();
        let unnamed: Vec<i64> = names
            .iter()
            .filter(|(_, name)| name.is_none())
            .map(|(file, _)| i64::from(*file))
            .collect();
        let adopted = adopted.map(adopted_text).transpose()?.flatten();
        let held = held.to_vec();
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, "record_torrent_rename", |tx| {
                let (named, unnamed, adopted, held) = (
                    named.clone(),
                    unnamed.clone(),
                    adopted.clone(),
                    held.clone(),
                );
                let paths = Arc::clone(&paths);
                let named_paths = Arc::clone(&named_paths);
                Box::pin(async move {
                    hold_paths_tx(tx).await?;
                    if let Some(other) = leaving_tx(tx, id, &named_paths).await? {
                        return Ok(PathsWritten::Leaving(other));
                    }
                    let changed = match adopted {
                        Some(adopted) => {
                            tx.execute(
                                "UPDATE torrents SET adopted = {}, held_set = {} WHERE job_id = {}",
                                &[
                                    SqlArg::OptText(Some(adopted)),
                                    SqlArg::Bool(true),
                                    SqlArg::I64(id),
                                ],
                            )
                            .await?
                        }
                        None => {
                            tx.execute(
                                "UPDATE torrents SET held_set = {} WHERE job_id = {}",
                                &[SqlArg::Bool(true), SqlArg::I64(id)],
                            )
                            .await?
                        }
                    };
                    if changed == 0 {
                        return Ok(PathsWritten::NoTorrent);
                    }
                    save_file_names(tx, id, &named, &unnamed).await?;
                    replace_tx(tx, id, &paths).await?;
                    tx.execute(
                        "DELETE FROM torrent_held_paths WHERE job_id = {}",
                        &[SqlArg::I64(id)],
                    )
                    .await?;
                    insert_held_tx(tx, id, &held).await?;
                    Ok(PathsWritten::Written)
                })
            })
            .await
        })
    }

    // The names a torrent's renamed files go by, by file: one read by the
    // table's key. A row this build cannot place is no name: that file
    // goes by its metainfo's.
    fn torrent_file_names(&self, job_id: JobId) -> Result<super::model::Renamed, StateError> {
        let id = stored(job_id.0)?;
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            let rows = SqlRuntime::fetch_all(
                datastore.read_exec(),
                "SELECT file_index, name FROM torrent_file_names WHERE job_id = {}",
                &[SqlArg::I64(id)],
            )
            .await?;
            let mut names = super::model::Renamed::new();
            for row in &rows {
                if let Ok(file) = u32::try_from(row.i64("file_index")?) {
                    names.insert(file, row.text("name")?);
                }
            }
            Ok(names)
        })
    }

    // The name the torrent is shown by, None for its metainfo's.
    fn set_torrent_custom_name(
        &self,
        job_id: JobId,
        name: Option<&str>,
    ) -> Result<bool, StateError> {
        let args = vec![
            SqlArg::OptText(name.map(str::to_owned)),
            SqlArg::I64(stored(job_id.0)?),
        ];
        self.set_torrent_column("custom_name", args)
    }

    // The files [`Self::finish_torrent_unpack`] kept, relative to the
    // directory the torrent's files are in.
    fn torrent_outputs(&self, job_id: JobId) -> Result<Vec<String>, StateError> {
        let id = stored(job_id.0)?;
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            let rows = SqlRuntime::fetch_all(
                datastore.read_exec(),
                "SELECT name FROM torrent_outputs WHERE job_id = {} ORDER BY place",
                &[SqlArg::I64(id)],
            )
            .await?;
            rows.into_iter().map(|row| row.text("name")).collect()
        })
    }

    // At most `limit` of [`Self::torrent_outputs`] after the first `offset`,
    // in the order they are kept, the page taken in SQL by the table's key.
    fn torrent_outputs_page(
        &self,
        job_id: JobId,
        offset: usize,
        limit: usize,
    ) -> Result<Vec<String>, StateError> {
        let id = stored(job_id.0)?;
        let offset = i64::try_from(offset).unwrap_or(i64::MAX);
        let limit = i64::try_from(limit).unwrap_or(i64::MAX);
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            let rows = SqlRuntime::fetch_all(
                datastore.read_exec(),
                TORRENT_OUTPUTS_PAGE,
                &[SqlArg::I64(id), SqlArg::I64(limit), SqlArg::I64(offset)],
            )
            .await?;
            rows.into_iter().map(|row| row.text("name")).collect()
        })
    }

    // What was on disk where the torrent's files go before Weaver wrote
    // them; nothing kept is nothing adopted.
    #[cfg(any(test, feature = "test-support"))]
    fn set_torrent_adopted(
        &self,
        job_id: JobId,
        adopted: &super::model::Adopted,
    ) -> Result<bool, StateError> {
        let args = vec![
            SqlArg::OptText(adopted_text(adopted)?),
            SqlArg::I64(stored(job_id.0)?),
        ];
        self.set_torrent_column("adopted", args)
    }

    // A row from before what was there was kept: `adopted` never written.
    #[cfg(any(test, feature = "test-support"))]
    fn forget_torrent_adopted(&self, job_id: JobId) -> Result<bool, StateError> {
        let args = vec![SqlArg::OptText(None), SqlArg::I64(stored(job_id.0)?)];
        self.set_torrent_column("adopted", args)
    }

    // What was on disk where the torrent's files go before Weaver wrote
    // them; None when that was never written (a row from before it was
    // kept), which is not known and takes no file.
    fn torrent_adopted(&self, job_id: JobId) -> Result<Option<super::model::Adopted>, StateError> {
        let id = stored(job_id.0)?;
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            let row = SqlRuntime::fetch_optional(
                datastore.read_exec(),
                "SELECT adopted FROM torrents WHERE job_id = {}",
                &[SqlArg::I64(id)],
            )
            .await?;
            let Some(text) = row
                .map(|row| row.opt_text("adopted"))
                .transpose()?
                .flatten()
            else {
                return Ok(None);
            };
            serde_json::from_str(&text)
                .map(Some)
                .map_err(|error| StateError::Database(error.to_string()))
        })
    }

    // `torrent_adopted` and `torrent_outputs` of each of `job_ids`, read in
    // as few statements as the bind limit allows, each torrent's answer as
    // those two give it: a torrent with no row has nothing adopted known and
    // no outputs, a value that does not decode is that torrent's error, and
    // a read that fails is the error of every torrent it read.
    fn torrents_made(&self, job_ids: &[JobId]) -> HashMap<JobId, MadeRead> {
        let mut made = HashMap::with_capacity(job_ids.len());
        let mut ids = Vec::with_capacity(job_ids.len());
        for &job_id in job_ids {
            match stored(job_id.0) {
                Ok(id) => ids.push((job_id, id)),
                Err(error) => {
                    let again = StateError::Database(error.to_string());
                    made.insert(job_id, (Err(error), Err(again)));
                }
            }
        }
        let datastore = self.borrow().datastore();
        let chunk =
            weaver_server_db::persistence::sql_runtime::max_rows_for_engine(datastore.engine(), 1);
        for ids in ids.chunks(chunk.max(1)) {
            let list = vec!["{}"; ids.len()].join(", ");
            let args: Vec<SqlArg> = ids.iter().map(|(_, id)| SqlArg::I64(*id)).collect();
            let datastore = self.borrow().datastore();
            let rows = self.borrow().run_sql_blocking_read(async move {
                let rows = SqlRuntime::fetch_all(
                    datastore.read_exec(),
                    &format!("SELECT job_id, adopted FROM torrents WHERE job_id IN ({list})"),
                    &args,
                )
                .await?;
                let rows = rows
                    .into_iter()
                    .map(|row| Ok((row.i64("job_id")?, row.opt_text("adopted"))))
                    .collect::<Result<Vec<_>, StateError>>()?;
                let outputs = outputs_among(&datastore, &list, &args).await?;
                Ok::<_, StateError>((rows, outputs))
            });
            let (rows, placed) = match rows {
                Ok(read) => read,
                Err(error) => {
                    for (job_id, _) in ids {
                        made.insert(
                            *job_id,
                            (
                                Err(StateError::Database(error.to_string())),
                                Err(StateError::Database(error.to_string())),
                            ),
                        );
                    }
                    continue;
                }
            };
            let mut found: HashMap<i64, _> = rows.into_iter().collect();
            let mut outputs: HashMap<JobId, Vec<String>> = HashMap::new();
            for (job_id, name) in placed {
                outputs.entry(job_id).or_default().push(name);
            }
            for (job_id, id) in ids {
                let adopted = found.remove(id).unwrap_or(Ok(None));
                let adopted = adopted.and_then(|text| {
                    text.map(|text| {
                        serde_json::from_str(&text)
                            .map_err(|error| StateError::Database(error.to_string()))
                    })
                    .transpose()
                });
                let outputs = outputs.remove(job_id).unwrap_or_default();
                made.insert(*job_id, (adopted, Ok(outputs)));
            }
        }
        made
    }

    // The trackers of each torrent `edits` names, as `set_torrent_trackers`
    // writes one torrent's, in one transaction of few statements. Returns
    // the torrents that exist, which alone are written.
    fn set_torrents_trackers(
        &self,
        edits: Vec<TrackerEdit>,
    ) -> Result<Commit<TrackerBatch>, StateError> {
        if edits.is_empty() {
            return Ok(Commit::Confirmed(TrackerBatch {
                written: Default::default(),
                changed: None,
            }));
        }
        let edits: Vec<(i64, TrackerEdit)> = edits
            .into_iter()
            .map(|edit| Ok((stored(edit.job_id.0)?, edit)))
            .collect::<Result<_, StateError>>()?;
        let edits = std::sync::Arc::new(edits);
        let key = self.borrow().encryption_key().cloned();
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking(async move {
            SqlRuntime::run_observed_transaction(&datastore, "set_torrents_trackers", |tx| {
                let edits = std::sync::Arc::clone(&edits);
                let key = key.clone();
                Box::pin(async move {
                    let ids: Vec<i64> = edits.iter().map(|(id, _)| *id).collect();
                    let mut known = std::collections::HashSet::with_capacity(ids.len());
                    for chunk in ids.chunks(
                        weaver_server_db::persistence::sql_runtime::max_rows_for_tx(tx, 1),
                    ) {
                        let list = vec!["{}"; chunk.len()].join(", ");
                        let args: Vec<SqlArg> = chunk.iter().map(|id| SqlArg::I64(*id)).collect();
                        let rows = tx
                            .fetch_all(
                                &format!("SELECT job_id FROM torrents WHERE job_id IN ({list})"),
                                &args,
                            )
                            .await?;
                        for row in rows {
                            known.insert(row.i64("job_id")?);
                        }
                        tx.execute(
                            &format!("DELETE FROM torrent_trackers WHERE job_id IN ({list})"),
                            &args,
                        )
                        .await?;
                    }
                    let rows: Vec<(i64, &TrackerEntry)> = edits
                        .iter()
                        .filter(|(id, _)| known.contains(id))
                        .flat_map(|(id, edit)| {
                            edit.trackers.iter().map(move |tracker| (*id, tracker))
                        })
                        .collect();
                    insert_tracker_rows(tx, &rows, key.as_ref()).await?;
                    let marked: Vec<_> = edits
                        .iter()
                        .filter_map(|(id, edit)| (edit.i2p && known.contains(id)).then_some(*id))
                        .collect();
                    let changed = mark_i2p_tx(tx, &marked, true).await?;
                    let written = edits
                        .iter()
                        .filter_map(|(id, edit)| known.contains(id).then_some(edit.job_id))
                        .collect();
                    Ok(TrackerBatch { written, changed })
                })
            })
            .await
        })
    }

    // The service still excludes every other writer of the torrent's
    // mark. If the original backend still holds its row lock we cannot
    // trust a snapshot yet. Refuse the read so the caller stays closed.
    fn tracker_mark_after_commit(&self, id: i64) -> Result<Option<bool>, StateError> {
        let db = self.borrow().datastore();
        self.borrow().run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&db, "tracker_mark_after_commit", |tx| {
                Box::pin(async move {
                    let query = match tx {
                        SqlTx::Postgres(_) => {
                            "SELECT i2p FROM torrents WHERE job_id = {} FOR UPDATE NOWAIT"
                        }
                        SqlTx::Sqlite(_) => "SELECT i2p FROM torrents WHERE job_id = {}",
                    };
                    tx.fetch_optional(query, &[SqlArg::I64(id)])
                        .await?
                        .map(|row| row.bool("i2p"))
                        .transpose()
                })
            })
            .await
        })
    }

    // Whether each of a batch of torrents unpacks, that column alone, in
    // one transaction of few statements: what a page of a start's load
    // fixes for the torrents kept before the column was.
    fn set_torrents_unpack_in_force(&self, unpacks: &[(JobId, bool)]) -> Result<(), StateError> {
        if unpacks.is_empty() {
            return Ok(());
        }
        let rows = unpacks
            .iter()
            .map(|&(job_id, unpack)| Ok((stored(job_id.0)?, SqlArg::Bool(unpack))))
            .collect::<Result<Vec<_>, StateError>>()?;
        let rows = std::sync::Arc::new(rows);
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, "set_torrents_unpack_in_force", |tx| {
                let rows = std::sync::Arc::clone(&rows);
                Box::pin(async move { update_column_tx(tx, "unpack_in_force", &rows).await })
            })
            .await
        })
    }

    // A batch of torrents short of complete again, that column alone, in one
    // transaction of few statements: what a page of a start's load writes
    // for the torrents stored complete that want a file they lack.
    fn clear_torrents_completed(&self, job_ids: &[JobId]) -> Result<(), StateError> {
        if job_ids.is_empty() {
            return Ok(());
        }
        let rows = job_ids
            .iter()
            .map(|job_id| Ok((stored(job_id.0)?, SqlArg::OptI64(None))))
            .collect::<Result<Vec<_>, StateError>>()?;
        let rows = std::sync::Arc::new(rows);
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, "clear_torrents_completed", |tx| {
                let rows = std::sync::Arc::clone(&rows);
                Box::pin(async move { update_column_tx(tx, "completed_at_ms", &rows).await })
            })
            .await
        })
    }

    // The categories and the forced flags of a batch of torrents, each its
    // one column and no other, in one transaction of few statements.
    fn set_torrent_categories_and_forced(
        &self,
        categories: &[(JobId, Option<u32>)],
        forced: &[(JobId, bool)],
    ) -> Result<(), StateError> {
        if categories.is_empty() && forced.is_empty() {
            return Ok(());
        }
        let categories = categories
            .iter()
            .map(|&(job_id, category_id)| {
                Ok((
                    stored(job_id.0)?,
                    SqlArg::OptI64(category_id.map(i64::from)),
                ))
            })
            .collect::<Result<Vec<_>, StateError>>()?;
        let forced = forced
            .iter()
            .map(|&(job_id, forced)| Ok((stored(job_id.0)?, SqlArg::Bool(forced))))
            .collect::<Result<Vec<_>, StateError>>()?;
        let columns = std::sync::Arc::new((categories, forced));
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, "set_torrent_categories_and_forced", |tx| {
                let columns = std::sync::Arc::clone(&columns);
                Box::pin(async move {
                    update_column_tx(tx, "category_id", &columns.0).await?;
                    update_column_tx(tx, "forced", &columns.1).await
                })
            })
            .await
        })
    }

    // A batch of torrents' own settings, each column for the torrents it
    // names and no other, in one transaction of few statements: what
    // `set_torrent_forced` and the other setters write one torrent at a
    // time.
    fn set_torrent_settings(&self, rows: &TorrentSettingRows) -> Result<(), StateError> {
        fn column<T>(
            rows: &[(JobId, T)],
            arg: impl Fn(&T) -> Result<SqlArg, StateError>,
        ) -> Result<Vec<(i64, SqlArg)>, StateError> {
            rows.iter()
                .map(|(job_id, value)| Ok((stored(job_id.0)?, arg(value)?)))
                .collect()
        }
        let limit = |limit: &Option<u64>| Ok(SqlArg::OptI64(limit.map(stored).transpose()?));
        let columns: Vec<(&'static str, Vec<(i64, SqlArg)>)> = vec![
            ("forced", column(&rows.forced, |on| Ok(SqlArg::Bool(*on)))?),
            (
                "sequential",
                column(&rows.sequential, |on| Ok(SqlArg::Bool(*on)))?,
            ),
            (
                "first_last_piece_first",
                column(&rows.first_last_piece_first, |on| Ok(SqlArg::Bool(*on)))?,
            ),
            (
                "super_seeding",
                column(&rows.super_seeding, |on| Ok(SqlArg::Bool(*on)))?,
            ),
            ("upload_limit", column(&rows.upload_limit, limit)?),
            ("download_limit", column(&rows.download_limit, limit)?),
            (
                "policy_override",
                column(&rows.policy_override, |policy| {
                    SeedingPolicy::kept(*policy)
                        .map(|policy| serde_json::to_string(&policy))
                        .transpose()
                        .map(SqlArg::OptText)
                        .map_err(|error| StateError::Database(error.to_string()))
                })?,
            ),
        ];
        let columns: Vec<_> = columns
            .into_iter()
            .filter(|(_, rows)| !rows.is_empty())
            .collect();
        if columns.is_empty() {
            return Ok(());
        }
        let columns = std::sync::Arc::new(columns);
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, "set_torrent_settings", |tx| {
                let columns = std::sync::Arc::clone(&columns);
                Box::pin(async move {
                    for (name, rows) in columns.iter() {
                        update_column_tx(tx, name, rows).await?;
                    }
                    Ok(())
                })
            })
            .await
        })
    }
}

trait TorrentsPersistenceColumnLocalQueries {
    fn set_torrent_column(&self, column: &str, args: Vec<SqlArg>) -> Result<bool, StateError>;
}

impl<T: TorrentDatabase> TorrentsPersistenceColumnLocalQueries for T {
    // Write one column of a torrent and no other, so the writers of
    // different columns never undo each other.
    fn set_torrent_column(&self, column: &str, args: Vec<SqlArg>) -> Result<bool, StateError> {
        let sql = format!("UPDATE torrents SET {column} = {{}} WHERE job_id = {{}}");
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking(async move {
            let changed = SqlRuntime::execute(datastore.write_exec(), &sql, &args).await?;
            Ok(changed > 0)
        })
    }
}

// The ledger, saved peers and kept pieces of the torrents `among`'s binds
// `args` name, by torrent, in one read by the table's key: what
// [`Database::get_torrent_counters`], [`Database::torrent_peers`] and
// [`Database::torrent_pieces`] give a torrent's restore. Each part reads on
// its own, so one that does not read is that part of that torrent's alone.
pub async fn counters_among(
    datastore: &weaver_server_db::persistence::sql_runtime::StoreDatastore,
    among: &str,
    args: &[SqlArg],
) -> Result<Vec<(JobId, CountersRow)>, StateError> {
    let rows = SqlRuntime::fetch_all(
        datastore.read_exec(),
        &format!(
            "SELECT job_id, uploaded_bytes, downloaded_bytes, active_duration_s,
                    last_seen_complete_ms, finished_duration_s, last_activity_ms,
                    consecutive_seeding_s, failed_bytes, redundant_bytes, pieces,
                    pieces_checking
               FROM torrent_counters WHERE job_id IN ({among})"
        ),
        args,
    )
    .await?;
    let mut saved = super::saved_peers::peers_among(datastore, among, args).await?;
    rows.iter()
        .map(|row| {
            let job_id = JobId(count(row, "job_id")?);
            let kept = row.opt_bytes("pieces").and_then(|bits| {
                bits.map(|bits| {
                    Ok(Kept {
                        bits,
                        checking: row.bool("pieces_checking")?,
                    })
                })
                .transpose()
            });
            let peers = Ok(saved
                .remove(&i64::try_from(job_id.0).unwrap_or(-1))
                .unwrap_or_default());
            Ok((
                job_id,
                CountersRow {
                    counters: counters_from_row(row),
                    peers,
                    kept,
                    stamps: Vec::new(),
                },
            ))
        })
        .collect()
}

// One torrent's counters row as a boot reads it.
pub struct CountersRow {
    pub counters: Result<TorrentCounters, StateError>,
    // The saved peers and bans, with what the database holds of them.
    pub peers: Result<(ResumePeers, PeersSaved), StateError>,
    pub kept: Result<Option<Kept>, StateError>,
    // Each file's time as taken with the pieces, read apart from the row
    // (`torrent_file_stamps`); none read, or none kept.
    pub stamps: Vec<(u32, i64)>,
}
