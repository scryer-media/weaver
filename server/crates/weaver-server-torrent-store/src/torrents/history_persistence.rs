// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use weaver_server_db::persistence::WriteLabel;

use super::file_paths::{UnpackedPathRows, add_unpacked_tx, hold_paths_tx, name_under};
use super::model::HistoryEnd;
use super::persistence::{RetiringMark, delete_torrents_tx, stored, update_column_tx};
use super::queries::{TorrentDatabase, count, metainfo_among, names_among, outputs_among};
use super::service::{folder_changed, resolved};
use weaver_server_base::jobs::ids::JobId;
use weaver_server_db::persistence::connection::Database as SqlDatabase;
use weaver_server_db::persistence::sql_runtime::{SqlArg, SqlRuntime, SqlTx, max_rows_for_engine};
use weaver_server_db::persistence::{StateError, TorrentColumn};
use weaver_server_disk::store::Location;
use weaver_server_history::history::persistence::{
    delete_by_job_tx, insert_copied_job_histories_tx, unique_runs,
};
use weaver_server_history::history::record::JobHistoryRow;
use weaver_server_jobs::jobs::job_failure::StoredFailureCause;
use weaver_server_jobs::jobs::model::CopiedHistoryStatus;

pub trait TorrentsPersistenceMarkTorrentRetiringInternalQueries {
    fn mark_torrent_retiring(&self, job_id: JobId, delete_files: bool) -> Result<(), StateError>;
    fn mark_torrents_retiring(&self, marks: &[(JobId, bool)]) -> Result<(), StateError>;
    fn torrent_is_retiring(&self, job_id: JobId) -> Result<bool, StateError>;
    fn retiring_torrents(&self) -> Result<Vec<RetiringRow>, StateError>;
    fn archive_retiring_torrents(&self, rows: Vec<RetiringHistory>) -> RetiringArchived;
}

impl<D: TorrentDatabase + 'static> TorrentsPersistenceMarkTorrentRetiringInternalQueries for D {
    // A removal's mark, before anything of the torrent goes: the flag that
    // it is leaving, and whether its files go with it (`delete_files`). A
    // stop from then on brings it back retiring, never live, and the next
    // start finishes the removal from its row.
    fn mark_torrent_retiring(&self, job_id: JobId, delete_files: bool) -> Result<(), StateError> {
        self.mark_torrents_retiring(&[(job_id, delete_files)])
    }

    // The removal marks of a batch of torrents (`mark_torrent_retiring`),
    // in one transaction of few statements. A torrent whose files go with it
    // has what unpacking placed for it among the path rows from here, so
    // until it is gone no torrent comes to list any file it is about to
    // delete (`file_paths::leaving_tx`); who listed one before the mark is
    // read after it.
    fn mark_torrents_retiring(&self, marks: &[(JobId, bool)]) -> Result<(), StateError> {
        #[cfg(any(test, feature = "test-support"))]
        match *MARK_REFUSED
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
        {
            Some(MarkRefusal::NoRoom) => {
                return Err(StateError::OutOfSpace(
                    weaver_server_db::persistence::NoRoom::Full,
                ));
            }
            Some(MarkRefusal::Failed) => {
                return Err(weaver_server_db::persistence::StoreFault::injected(
                    "the mark was refused",
                )
                .into());
            }
            None => {}
        }
        if marks.is_empty() {
            return Ok(());
        }
        let rows = marks
            .iter()
            .map(|&(job_id, delete_files)| {
                Ok((
                    stored(job_id.0)?,
                    SqlArg::Text(RetiringMark::of(delete_files).as_str().to_owned()),
                ))
            })
            .collect::<Result<Vec<_>, StateError>>()?;
        let going: Vec<i64> = marks
            .iter()
            .filter(|(_, delete_files)| *delete_files)
            .map(|(job_id, _)| stored(job_id.0))
            .collect::<Result<_, _>>()?;
        let unpacked = self.unpacked_rows(&going)?;
        let rows = std::sync::Arc::new((rows, unpacked));
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, WriteLabel::MarkTorrentsRetiring, |tx| {
                let rows = std::sync::Arc::clone(&rows);
                Box::pin(async move {
                    let (marks, unpacked) = &*rows;
                    hold_paths_tx(tx).await?;
                    update_column_tx(tx, "retiring", marks).await?;
                    add_unpacked_tx(tx, unpacked).await
                })
            })
            .await
        })
    }

    // Whether a removal has marked the torrent of `job_id` (`retiring`): an
    // add of the same torrent is refused as still being removed, not as a
    // duplicate. One read by key, only when an add finds the torrent.
    fn torrent_is_retiring(&self, job_id: JobId) -> Result<bool, StateError> {
        let id = stored(job_id.0)?;
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            let row = SqlRuntime::fetch_optional(
                datastore.read_exec(),
                "SELECT retiring FROM torrents WHERE job_id = {}",
                &[SqlArg::I64(id)],
            )
            .await?;
            Ok(row
                .map(|row| row.opt_text("retiring"))
                .transpose()?
                .flatten()
                .is_some())
        })
    }

    // Every torrent a removal left retiring, with what of its row finishing
    // the removal takes, and the history row its job has, if any. The rows
    // in one statement, served by the retiring index; their metainfo,
    // placed files and the names of their renamed files by their tables'
    // keys, a bind-sized chunk of torrents per
    // statement.
    fn retiring_torrents(&self) -> Result<Vec<RetiringRow>, StateError> {
        #[cfg(any(test, feature = "test-support"))]
        if RETIRING_READ_FAILS.load(std::sync::atomic::Ordering::Relaxed) {
            return Err(weaver_server_db::persistence::StoreFault::injected(
                "the retiring torrents do not read",
            )
            .into());
        }
        let key = self.borrow().encryption_key().cloned();
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            let rows = SqlRuntime::fetch_all(
                datastore.read_exec(),
                "SELECT t.job_id, t.retiring, t.name, t.custom_name, t.infohash_v1, t.infohash_v2, \
                        t.storage_dir, t.files_dir, t.resolved_dir, t.added_at_ms, \
                        CASE WHEN t.move_to IS NOT NULL THEN t.save_path END AS download_dir, \
                        t.completed_at_ms, h.status AS had_status, \
                        h.error_message AS had_error, \
                        h.failure_cause AS had_cause, h.total_bytes AS had_total, \
                        h.downloaded_bytes AS had_downloaded, h.category AS had_category \
                   FROM torrents t LEFT JOIN job_history h ON h.job_id = t.job_id \
                  WHERE t.retiring IS NOT NULL",
                &[],
            )
            .await?;
            let ids = rows
                .iter()
                .map(|row| count(row, TorrentColumn::JobId))
                .collect::<Result<Vec<_>, _>>()?;
            let mut metainfo = HashMap::new();
            let mut outputs: HashMap<JobId, Vec<String>> = HashMap::new();
            let mut renamed: HashMap<JobId, super::model::Renamed> = HashMap::new();
            // The attributes of the history rows their jobs have, which
            // the row written for each keeps.
            let stored_ids: Vec<i64> = ids.iter().map(|id| *id as i64).collect();
            let mut attributes =
                weaver_server_db::persistence::attribute_rows::JOB_HISTORY_ATTRIBUTES
                    .load(
                        weaver_server_db::persistence::attribute_rows::AttributeReader::Store(
                            &datastore,
                        ),
                        &stored_ids,
                    )
                    .await?;
            for chunk in ids.chunks(max_rows_for_engine(datastore.engine(), 1)) {
                let among = vec!["{}"; chunk.len()].join(", ");
                let args: Vec<SqlArg> = chunk.iter().map(|id| SqlArg::I64(*id as i64)).collect();
                metainfo.extend(metainfo_among(&datastore, &among, &args).await?);
                for (job_id, name) in outputs_among(&datastore, &among, &args).await? {
                    outputs.entry(job_id).or_default().push(name);
                }
                for (job_id, file, name) in names_among(&datastore, &among, &args).await? {
                    renamed.entry(job_id).or_default().insert(file, name);
                }
            }
            rows.iter()
                .zip(ids)
                .map(|(row, id)| {
                    let job_id = JobId(id);
                    retiring_row(
                        row,
                        weaver_server_db::persistence::attribute_rows::list_of(
                            attributes.remove(&(id as i64)).unwrap_or_default(),
                        ),
                        metainfo.remove(&job_id),
                        outputs.remove(&job_id).unwrap_or_default(),
                        renamed.remove(&job_id).unwrap_or_default(),
                        key.as_ref(),
                    )
                })
                .collect()
        })
    }

    // Each of `rows`, a retiring torrent's history row and the files it
    // lists, to history and out of the torrents: all in one transaction,
    // and when that fails, each in its own, so one row that cannot be
    // written holds back none of the others. A row left retiring never
    // loads as a live torrent; the service shows it and writes it through
    // the kept archives (`TorrentService::retry_retiring`).
    fn archive_retiring_torrents(&self, rows: Vec<RetiringHistory>) -> RetiringArchived {
        let mut archived = RetiringArchived::default();
        if rows.is_empty() {
            return archived;
        }
        match self.write_retiring(&rows) {
            Ok(written) => archived.written = written,
            Err(error) => {
                tracing::warn!(error = %error, "could not archive the retiring torrents at once; each goes on its own");
                for row in rows {
                    let job_id = row.0;
                    match self.write_retiring(std::slice::from_ref(&row)) {
                        Ok(one) => archived.written.extend(one),
                        Err(error) => {
                            tracing::warn!(job_id = job_id.0, error = %error, "could not archive a retiring torrent; it stays retiring and is retried");
                            archived.left.push(job_id);
                        }
                    }
                }
            }
        }
        archived
    }
}

trait TorrentsPersistenceWriteRetiringLocalQueries {
    fn write_retiring(&self, rows: &[RetiringHistory]) -> Result<Vec<JobId>, StateError>;
}

impl<D: TorrentDatabase + 'static> TorrentsPersistenceWriteRetiringLocalQueries for D {
    // `rows` to history, each with its status, out of the torrents, in one
    // transaction.
    fn write_retiring(&self, rows: &[RetiringHistory]) -> Result<Vec<JobId>, StateError> {
        #[cfg(any(test, feature = "test-support"))]
        if rows
            .iter()
            .any(|(job_id, ..)| RETIRING_REFUSED.lock().unwrap().contains(job_id))
        {
            return Err(weaver_server_db::persistence::StoreFault::injected(
                "refused the retiring torrent",
            )
            .into());
        }
        let rows = rows.to_vec();
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, WriteLabel::ArchiveRetiringTorrents, |tx| {
                let rows = rows.clone();
                Box::pin(async move {
                    for run in unique_runs(&rows, |(job_id, ..)| *job_id) {
                        let entries: Vec<(&JobHistoryRow, &CopiedHistoryStatus)> = run
                            .iter()
                            .map(|(_, entry, status, _)| (entry, status))
                            .collect();
                        insert_copied_job_histories_tx(tx, &entries).await?;
                        let lists = run
                            .iter()
                            .map(|(job_id, _, _, files)| Ok((stored(job_id.0)?, files.as_slice())))
                            .collect::<Result<Vec<_>, StateError>>()?;
                        write_histories_files_tx(tx, &lists).await?;
                        // Its torrent's file list is not read at a start:
                        // the row says nothing of which files are whole.
                        let unlisted = EndedFiles::default();
                        let unlisted: Vec<(i64, &EndedFiles)> =
                            lists.iter().map(|(id, _)| (*id, &unlisted)).collect();
                        write_histories_completed_tx(tx, &unlisted).await?;
                        let ids: Vec<i64> = lists.iter().map(|(id, _)| *id).collect();
                        delete_torrents_tx(tx, &ids).await?;
                    }
                    Ok(rows.iter().map(|(job_id, ..)| *job_id).collect())
                })
            })
            .await
        })
    }
}

// Test seam: the retiring torrents a start's archive refuses to write, in
// a batch or alone.
#[cfg(any(test, feature = "test-support"))]
pub static RETIRING_REFUSED: std::sync::Mutex<Vec<JobId>> = std::sync::Mutex::new(Vec::new());

// Test seam: the next batch of torrent history rows is refused for want of
// room, as one transaction, after its rows are written in it.
#[cfg(any(test, feature = "test-support"))]
pub static HISTORIES_REFUSED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

// Why the seam below refuses a removal's mark.
#[cfg(any(test, feature = "test-support"))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MarkRefusal {
    // The database's disk has no room for it.
    NoRoom,
    // The write failed in another way.
    Failed,
}

// Test seam: a removal's mark is refused.
#[cfg(any(test, feature = "test-support"))]
pub static MARK_REFUSED: std::sync::Mutex<Option<MarkRefusal>> = std::sync::Mutex::new(None);

// Test seam: the retiring torrents do not read.
#[cfg(any(test, feature = "test-support"))]
pub static RETIRING_READ_FAILS: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

// What a start's archive of the retiring torrents came to: the jobs written
// to history, and those left retiring, never live, for the service to retry.
#[derive(Debug, Default)]
pub struct RetiringArchived {
    pub written: Vec<JobId>,
    pub(crate) left: Vec<JobId>,
}

// A retiring torrent's row, as finishing its removal at a start reads it.
#[derive(Debug)]
pub struct RetiringRow {
    pub job_id: JobId,
    // Whether its removal asked for its files.
    pub delete_files: bool,
    pub(crate) metainfo: Option<Vec<u8>>,
    pub(crate) storage_dir: Option<String>,
    pub(crate) files_dir: Option<String>,
    // Where the folder its files are in led (`folder_changed`).
    pub(crate) resolved_dir: Option<String>,
    // The folder it downloads in before it moves under its save path: set
    // only while a move is owed.
    pub(crate) download_dir: Option<String>,
    pub(crate) outputs: Vec<String>,
    // The names its renamed files go by, by file: its files are removed
    // under those.
    pub(crate) renamed: super::model::Renamed,
    // Its history row as its torrents row gives it, kept from the one its
    // job has where there is one (a failed finish's status and why).
    pub(crate) history: JobHistoryRow,
    // The status the row is written with.
    pub(crate) status: CopiedHistoryStatus,
}

// A retiring torrent's history row as a start archives it: its job, the
// row, the status the row is written with, and the files it lists.
pub type RetiringHistory = (JobId, JobHistoryRow, CopiedHistoryStatus, Vec<HistoryFile>);

// `row` with the metainfo its torrent keeps, sealed as kept, and the files
// unpacking placed for it.
fn retiring_row(
    row: &weaver_server_db::persistence::sql_runtime::SqlRow,
    attributes: Vec<(String, String)>,
    metainfo: Option<Vec<u8>>,
    outputs: Vec<String>,
    renamed: super::model::Renamed,
    key: Option<&weaver_server_db::persistence::encryption::EncryptionKey>,
) -> Result<RetiringRow, StateError> {
    let job_id = JobId(count(row, TorrentColumn::JobId)?);
    let completed = row.opt_i64("completed_at_ms")?;
    let added = row.i64("added_at_ms")?;
    let hash = row
        .opt_bytes("infohash_v1")?
        .or(row.opt_bytes("infohash_v2")?);
    let had = row.opt_text("had_status")?;
    // The row its job already has keeps its status as stored, a word none
    // of the four included: that one is written back as it is.
    let had_row = had.is_some();
    let status = match had {
        Some(word) => CopiedHistoryStatus::of_stored(word),
        None => if completed.is_some() {
            HistoryEnd::Complete
        } else {
            HistoryEnd::Cancelled
        }
        .status()
        .into(),
    };
    let storage_dir = row.opt_text("storage_dir")?;
    let files_dir = row.opt_text("files_dir")?;
    let history = JobHistoryRow {
        output_share: None,
        failure: None,
        job_id: job_id.0,
        job_hash: hash,
        // The name it was shown by.
        name: match row.opt_text("custom_name")? {
            Some(name) => name,
            None => row.text("name")?,
        },
        status: status.recorded(),
        failure_cause: row
            .opt_text("had_cause")?
            .map(StoredFailureCause::of_stored),
        error_message: if had_row {
            row.opt_text("had_error")?
        } else {
            None
        },
        total_bytes: row
            .opt_i64("had_total")?
            .map_or(0, |bytes| bytes.max(0) as u64),
        downloaded_bytes: row
            .opt_i64("had_downloaded")?
            .map_or(0, |bytes| bytes.max(0) as u64),
        optional_recovery_bytes: 0,
        optional_recovery_downloaded_bytes: 0,
        failed_bytes: 0,
        health: 1000,
        category: row.opt_text("had_category")?,
        // Its own folder, or where its files are when it has none.
        output_dir: storage_dir.clone().or_else(|| files_dir.clone()),
        nzb_path: None,
        created_at: added / 1000,
        completed_at: completed.unwrap_or(added) / 1000,
        metadata: attributes.into(),
        server_attribution: None,
        protocol: weaver_server_jobs::jobs::model::Protocol::Torrent,
        archived_at: None,
    };
    Ok(RetiringRow {
        job_id,
        // A mark of any other word keeps its files, as one never asked.
        delete_files: RetiringMark::parse(&row.text("retiring")?) == Some(RetiringMark::Deleted),
        // One that does not open keeps its files, as one whose metainfo
        // does not read.
        metainfo: metainfo.and_then(|stored| match super::sealed::open_metainfo(key, stored) {
                Ok(metainfo) => Some(metainfo),
                Err(error) => {
                    tracing::warn!(job_id = job_id.0, error = %error, "a removed torrent's metainfo does not decrypt; its files stay");
                    None
                }
            }),
        storage_dir,
        files_dir,
        resolved_dir: row.opt_text("resolved_dir")?,
        download_dir: row.opt_text("download_dir")?,
        outputs,
        renamed,
        history,
        status,
    })
}

// A file a torrent's job wrote, as its history row lists it: an absolute
// path, and whether it goes `whole`, with what is in it (what unpacking
// placed), or only as a file (the torrent's own).
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct HistoryFile {
    pub path: String,
    pub whole: bool,
}

// The files a torrent's job wrote, listed with its history row in `tx` in
// place of any list before: an archive from history removes these. In
// bind-sized chunks, each one statement.
pub async fn write_history_files_tx(
    tx: &mut SqlTx<'_>,
    job_id: i64,
    files: &[HistoryFile],
) -> Result<(), StateError> {
    tx.execute(
        "DELETE FROM job_history_files WHERE job_id = {}",
        &[SqlArg::I64(job_id)],
    )
    .await?;
    // One row a path: one listed twice goes whole if either says so.
    let mut files: Vec<&HistoryFile> = files.iter().collect();
    files.sort_unstable_by(|a, b| a.path.cmp(&b.path).then(b.whole.cmp(&a.whole)));
    files.dedup_by(|later, kept| later.path == kept.path);
    let rows = weaver_server_db::persistence::sql_runtime::max_rows_for_tx(tx, 3);
    for chunk in files.chunks(rows) {
        let values = vec!["({}, {}, {})"; chunk.len()].join(", ");
        let mut args = Vec::with_capacity(chunk.len() * 3);
        for file in chunk {
            args.push(SqlArg::I64(job_id));
            args.push(SqlArg::Text(file.path.clone()));
            args.push(SqlArg::Bool(file.whole));
        }
        tx.execute(
            &format!("INSERT INTO job_history_files (job_id, path, whole) VALUES {values}"),
            &args,
        )
        .await?;
    }
    Ok(())
}

// `write_history_files_tx` of each of `lists`, a job's id and its files, in
// `tx`: one statement per bind-sized chunk. A job appears once.
pub async fn write_histories_files_tx(
    tx: &mut SqlTx<'_>,
    lists: &[(i64, &[HistoryFile])],
) -> Result<(), StateError> {
    let ids: Vec<i64> = lists.iter().map(|(job_id, _)| *job_id).collect();
    delete_by_job_tx(tx, "job_history_files", &ids).await?;
    let mut rows: Vec<(i64, &HistoryFile)> = Vec::new();
    for (job_id, files) in lists {
        // One row a path: one listed twice goes whole if either says so.
        let mut files: Vec<&HistoryFile> = files.iter().collect();
        files.sort_unstable_by(|a, b| a.path.cmp(&b.path).then(b.whole.cmp(&a.whole)));
        files.dedup_by(|later, kept| later.path == kept.path);
        rows.extend(files.into_iter().map(|file| (*job_id, file)));
    }
    let per = weaver_server_db::persistence::sql_runtime::max_rows_for_tx(tx, 3);
    for chunk in rows.chunks(per) {
        let values = vec!["({}, {}, {})"; chunk.len()].join(", ");
        let mut args = Vec::with_capacity(chunk.len() * 3);
        for (job_id, file) in chunk {
            args.push(SqlArg::I64(*job_id));
            args.push(SqlArg::Text(file.path.clone()));
            args.push(SqlArg::Bool(file.whole));
        }
        tx.execute(
            &format!("INSERT INTO job_history_files (job_id, path, whole) VALUES {values}"),
            &args,
        )
        .await?;
    }
    Ok(())
}

// The files a torrent's job held whole as it went to history, from its own
// file list: the folder they are under, and each one's path relative to it,
// in the order the job lists them.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CompletedList {
    pub root: String,
    pub files: Vec<String>,
}

// What a torrent had of its files as its job went to history: those it held
// whole, when it ended complete and its file list is known, and where its
// save folder led, which its row may not have yet.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct EndedFiles {
    pub completed: Option<CompletedList>,
    pub led: Option<String>,
}

impl From<Option<CompletedList>> for EndedFiles {
    fn from(completed: Option<CompletedList>) -> Self {
        Self {
            completed,
            led: None,
        }
    }
}

// The completed files of each of `lists`, a job's id and what it ended with,
// with its history row in `tx`, in place of any list before: a job with
// none comes to have none. A job appears once. Where its folder led is as its
// torrent's row has it, or as it ended with while that row has none; a
// history row written again once both are gone keeps what it had. One
// statement per bind-sized chunk for each of the clear, the folders and the
// files.
pub async fn write_histories_completed_tx(
    tx: &mut SqlTx<'_>,
    lists: &[(i64, &EndedFiles)],
) -> Result<(), StateError> {
    let ids: Vec<i64> = lists.iter().map(|(job_id, _)| *job_id).collect();
    delete_by_job_tx(tx, "job_history_completed_files", &ids).await?;
    for chunk in lists.chunks(weaver_server_db::persistence::sql_runtime::max_rows_for_tx(
        tx, 5,
    )) {
        let cases = vec!["WHEN {} THEN {}"; chunk.len()].join(" ");
        let among = vec!["{}"; chunk.len()].join(", ");
        let mut args = Vec::with_capacity(chunk.len() * 5);
        for (job_id, ended) in chunk {
            args.push(SqlArg::I64(*job_id));
            let root = ended.completed.as_ref().map(|list| list.root.clone());
            args.push(SqlArg::OptText(root));
        }
        for (job_id, ended) in chunk {
            args.push(SqlArg::I64(*job_id));
            args.push(SqlArg::OptText(ended.led.clone()));
        }
        args.extend(chunk.iter().map(|(job_id, _)| SqlArg::I64(*job_id)));
        tx.execute(
            &format!(
                "UPDATE job_history SET completed_files_root = CASE job_id {cases} END, \
                        completed_files_resolved = COALESCE( \
                        (SELECT resolved_dir FROM torrents \
                          WHERE torrents.job_id = job_history.job_id), \
                        CASE job_id {cases} END, \
                        completed_files_resolved) \
                  WHERE job_id IN ({among})"
            ),
            &args,
        )
        .await?;
    }
    let rows: Vec<(i64, usize, &String)> = lists
        .iter()
        .filter_map(|(job_id, ended)| Some((*job_id, ended.completed.as_ref()?)))
        .flat_map(|(job_id, list)| {
            list.files
                .iter()
                .enumerate()
                .map(move |(ordinal, path)| (job_id, ordinal, path))
        })
        .collect();
    let per = weaver_server_db::persistence::sql_runtime::max_rows_for_tx(tx, 3);
    for chunk in rows.chunks(per) {
        let values = vec!["({}, {}, {})"; chunk.len()].join(", ");
        let mut args = Vec::with_capacity(chunk.len() * 3);
        for (job_id, ordinal, path) in chunk {
            args.push(SqlArg::I64(*job_id));
            args.push(SqlArg::I64(*ordinal as i64));
            args.push(SqlArg::Text((*path).clone()));
        }
        tx.execute(
            &format!(
                "INSERT INTO job_history_completed_files (job_id, ordinal, path) VALUES {values}"
            ),
            &args,
        )
        .await?;
    }
    Ok(())
}

// The files a torrent's history row lists, for an archive from history.
pub trait TorrentsPersistenceJobHistoryFilesInternalQueries {
    fn job_history_files(
        &self,
        job_ids: &[JobId],
    ) -> Result<std::collections::BTreeMap<JobId, Vec<HistoryFile>>, StateError>;
}

impl TorrentsPersistenceJobHistoryFilesInternalQueries for SqlDatabase {
    fn job_history_files(
        &self,
        job_ids: &[JobId],
    ) -> Result<std::collections::BTreeMap<JobId, Vec<HistoryFile>>, StateError> {
        if job_ids.is_empty() {
            return Ok(Default::default());
        }
        let datastore = self.datastore();
        let ids = job_ids.iter().map(|id| id.0 as i64).collect::<Vec<_>>();
        self.run_sql_blocking_read(async move {
            let mut files = std::collections::BTreeMap::<JobId, Vec<HistoryFile>>::new();
            let rows_per =
                weaver_server_db::persistence::sql_runtime::max_rows_for_engine(datastore.engine(), 1);
            for chunk in ids.chunks(rows_per) {
                let placeholders = vec!["{}"; chunk.len()].join(", ");
                let args = chunk.iter().copied().map(SqlArg::I64).collect::<Vec<_>>();
                let rows = SqlRuntime::fetch_all(
                    datastore.read_exec(),
                    &format!(
                        "SELECT job_id, path, whole FROM job_history_files WHERE job_id IN ({placeholders})"
                    ),
                    &args,
                )
                .await?;
                for row in rows {
                    files
                        .entry(JobId(count(&row, TorrentColumn::JobId)?))
                        .or_default()
                        .push(HistoryFile {
                            path: row.text("path")?,
                            whole: row.bool("whole")?,
                        });
                }
            }
            Ok(files)
        })
    }
}

// What a torrent job's history row lists: its files, and the folder it says
// they were in as it ended, kept only of one that ended complete, and where
// that folder `led` then.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct HistoryList {
    pub files: Vec<HistoryFile>,
    pub root: Option<Location>,
    pub led: Option<String>,
}

// The folder a finished torrent's files are in, and where it led.
const HISTORY_FILES_ROOT: &str = "SELECT COALESCE(completed_files_root, output_dir) AS root, \
             completed_files_resolved AS led \
      FROM job_history WHERE job_id = {}";

// Whether a finished torrent's list has a file at one of a path's
// spellings. What it lists whole is a folder of its own, no file of it.
pub const HISTORY_FILE_AT_SQL: &str = "SELECT path FROM job_history_files \
      WHERE job_id = {} AND path IN ({}, {}, {}, {}) AND whole = {} LIMIT 1";

pub trait TorrentsPersistenceTorrentHistoryListsInternalQueries {
    fn torrent_history_lists(
        &self,
        job_ids: &[JobId],
    ) -> Result<std::collections::BTreeMap<JobId, HistoryList>, StateError>;
    fn history_job_is_torrent(&self, job_id: JobId) -> Result<bool, StateError>;
    fn listed_history_dirs(
        &self,
        dirs: &[(JobId, Location)],
    ) -> Result<std::collections::HashSet<Location>, StateError>;
    fn history_file_named(
        &self,
        job_id: JobId,
        requested: &str,
    ) -> Result<Option<(Location, String)>, StateError>;
}

impl TorrentsPersistenceTorrentHistoryListsInternalQueries for SqlDatabase {
    // The list of every torrent job's history row among `job_ids`, empty for
    // one that lists nothing: a torrent's job is removed from by its list
    // alone, never as an NZB job's output folder is, whatever it lists. One
    // batched read of the lists and one of which rows are torrents', each
    // served by its key.
    fn torrent_history_lists(
        &self,
        job_ids: &[JobId],
    ) -> Result<std::collections::BTreeMap<JobId, HistoryList>, StateError> {
        let mut lists: std::collections::BTreeMap<JobId, HistoryList> = self
            .job_history_files(job_ids)?
            .into_iter()
            .map(|(job_id, files)| {
                let list = HistoryList {
                    files,
                    ..HistoryList::default()
                };
                (job_id, list)
            })
            .collect();
        if job_ids.is_empty() {
            return Ok(lists);
        }
        let datastore = self.datastore();
        let ids = job_ids.iter().map(|id| id.0 as i64).collect::<Vec<_>>();
        let torrents = self.run_sql_blocking_read(async move {
            let mut torrents = Vec::new();
            let rows_per = weaver_server_db::persistence::sql_runtime::max_rows_for_engine(
                datastore.engine(),
                1,
            );
            for chunk in ids.chunks(rows_per) {
                let placeholders = vec!["{}"; chunk.len()].join(", ");
                let mut args = vec![SqlArg::Text(
                    weaver_server_jobs::jobs::model::Protocol::Torrent
                        .as_str()
                        .to_owned(),
                )];
                args.extend(chunk.iter().copied().map(SqlArg::I64));
                let rows = SqlRuntime::fetch_all(
                    datastore.read_exec(),
                    &format!(
                        "SELECT job_id, completed_files_root, completed_files_resolved \
                           FROM job_history \
                          WHERE protocol = {{}} AND job_id IN ({placeholders})"
                    ),
                    &args,
                )
                .await?;
                for row in rows {
                    let root = row.opt_text("completed_files_root")?;
                    torrents.push((
                        JobId(count(&row, TorrentColumn::JobId)?),
                        root.as_deref().map(Location::from_text),
                        row.opt_text("completed_files_resolved")?,
                    ));
                }
            }
            Ok(torrents)
        })?;
        for (job_id, root, led) in torrents {
            let list = lists.entry(job_id).or_default();
            list.root = root;
            list.led = led;
        }
        Ok(lists)
    }

    // Whether `job_id` is a torrent's job in history: one read of its
    // protocol by the history key.
    fn history_job_is_torrent(&self, job_id: JobId) -> Result<bool, StateError> {
        let id = stored(job_id.0)?;
        let datastore = self.datastore();
        self.run_sql_blocking_read(async move {
            let row = SqlRuntime::fetch_optional(
                datastore.read_exec(),
                "SELECT 1 AS found FROM job_history WHERE job_id = {} AND protocol = {}",
                &[
                    SqlArg::I64(id),
                    SqlArg::Text(
                        weaver_server_jobs::jobs::model::Protocol::Torrent
                            .as_str()
                            .to_owned(),
                    ),
                ],
            )
            .await?;
            Ok(row.is_some())
        })
    }

    // The folder a finished torrent's files are in, and the name there of
    // the one `requested` names, when its history row lists it. None once the
    // folder leads elsewhere than when the row was written, where the row says
    // where it led. One read of the row and one of its list, each by its key.
    fn history_file_named(
        &self,
        job_id: JobId,
        requested: &str,
    ) -> Result<Option<(Location, String)>, StateError> {
        let id = stored(job_id.0)?;
        let datastore = self.datastore();
        let row = self.run_sql_blocking_read(async move {
            SqlRuntime::fetch_optional(
                datastore.read_exec(),
                HISTORY_FILES_ROOT,
                &[SqlArg::I64(id)],
            )
            .await?
            .map(|row| Ok((row.opt_text("root")?, row.opt_text("led")?)))
            .transpose()
        })?;
        let Some((Some(root), led)) = row else {
            return Ok(None);
        };
        let root = Location::from_text(&root);
        if folder_changed(&root, led.as_deref()) {
            return Ok(None);
        }
        let Some(name) = name_under(&root, requested) else {
            return Ok(None);
        };
        // The list has each path as the torrent held it: under the folder as
        // given or as the filesystem spells it, its parts joined either way.
        let parts: PathBuf = name.split('/').collect();
        let mut args = vec![SqlArg::I64(id)];
        for dir in [root.clone(), resolved(&root)] {
            for path in [dir.join(&parts), dir.join(Path::new(&name))] {
                args.push(SqlArg::Text(path.into_text()));
            }
        }
        args.push(SqlArg::Bool(false));
        let datastore = self.datastore();
        let listed = self.run_sql_blocking_read(async move {
            SqlRuntime::fetch_optional(datastore.read_exec(), HISTORY_FILE_AT_SQL, &args).await
        })?;
        Ok(listed.map(|_| (root, name)))
    }

    // Which of `dirs`, each with the job whose marker it carries, that job's
    // history row lists: a torrent's kept unpacking folder, recorded as an
    // NZB job's working folder is, which a start-up sweep leaves for an
    // archive to take. One statement per bind-sized chunk, each served by
    // the list's key.
    fn listed_history_dirs(
        &self,
        dirs: &[(JobId, Location)],
    ) -> Result<std::collections::HashSet<Location>, StateError> {
        if dirs.is_empty() {
            return Ok(Default::default());
        }
        let pairs = dirs
            .iter()
            .map(|(job_id, dir)| Ok((stored(job_id.0)?, dir.to_string())))
            .collect::<Result<Vec<_>, StateError>>()?;
        let datastore = self.datastore();
        self.run_sql_blocking_read(async move {
            let mut listed = std::collections::HashSet::new();
            let rows_per = weaver_server_db::persistence::sql_runtime::max_rows_for_engine(
                datastore.engine(),
                2,
            );
            for chunk in pairs.chunks(rows_per) {
                let filters = vec!["(job_id = {} AND path = {})"; chunk.len()].join(" OR ");
                let args = chunk
                    .iter()
                    .flat_map(|(job_id, path)| [SqlArg::I64(*job_id), SqlArg::Text(path.clone())])
                    .collect::<Vec<_>>();
                let rows = SqlRuntime::fetch_all(
                    datastore.read_exec(),
                    &format!("SELECT path FROM job_history_files WHERE {filters}"),
                    &args,
                )
                .await?;
                for row in rows {
                    listed.insert(Location::from_text(&row.text("path")?));
                }
            }
            Ok(listed)
        })
    }
}
