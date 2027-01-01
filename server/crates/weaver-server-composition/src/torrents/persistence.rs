// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use crate::StateError;
use crate::history::record::JobHistoryRow;
use crate::jobs::model::CopiedHistoryStatus;
use crate::persistence::sql_runtime::{SqlRuntime, SqlTx};
use weaver_server_db::persistence::WriteLabel;
use weaver_server_history::history::persistence::unique_runs;
pub use weaver_server_torrent_store::torrents::history_persistence::*;
pub use weaver_server_torrent_store::torrents::persistence::TorrentsPersistenceInsertTorrentQueries;
pub use weaver_server_torrent_store::torrents::persistence::{
    BeginsWith, FilesMove, FolderRecord, MadeRead, OwedMove, RetiringMark, TORRENT_OUTPUTS_PAGE,
    TorrentSeedWrites, TorrentSettingRows, TorrentsPersistenceInsertPlacedTorrentInternalQueries,
    TorrentsPersistenceLiveHeldPathsInternalQueries, update_column_tx, update_table_column_tx,
};
use weaver_server_torrent_store::torrents::persistence::{
    delete_torrent_tx, delete_torrents_tx, stored,
};

impl crate::persistence::DatabaseWriterExecutor {
    // A torrent's job's history row, written in one transaction on the
    // writer's path, which keeps it for want of room as it keeps an NZB
    // job's archive. When the job `retires` the torrent leaves in the same
    // write, as `delete_torrent` removes it: no reader finds the job in
    // neither, so an event raised for it while it was live is still queued
    // for it after. Otherwise the torrent stays and seeds on. The row is
    // written with `status`.
    pub(crate) fn write_torrent_history(
        &self,
        entry: &JobHistoryRow,
        status: &CopiedHistoryStatus,
        retires: bool,
        files: &[HistoryFile],
        completed: Option<&std::sync::Arc<CompletedList>>,
    ) -> Result<(), StateError> {
        let id = stored(entry.job_id)?;
        let datastore = self.datastore();
        let entry = entry.clone();
        let status = status.clone();
        let files = files.to_vec();
        let completed = completed.cloned();
        self.run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, WriteLabel::WriteTorrentHistory, |tx| {
                let entry = entry.clone();
                let status = status.clone();
                let files = files.clone();
                let completed = completed.clone();
                Box::pin(async move {
                    torrent_history_tx(
                        tx,
                        id,
                        &entry,
                        &status,
                        retires,
                        &files,
                        completed.as_deref(),
                    )
                    .await
                })
            })
            .await
        })
        .inspect(|()| self.count_history_write())
    }

    // The history rows of a batch of torrents' jobs (`write_torrent_history`
    // of each, in order), in one transaction: all of them are written, or
    // none is.
    pub(crate) fn write_torrent_histories(
        &self,
        entries: Vec<TorrentHistoryWrite>,
    ) -> Result<(), StateError> {
        for entry in &entries {
            stored(entry.0.job_id)?;
        }
        let entries = std::sync::Arc::new(entries);
        let datastore = self.datastore();
        self.run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, WriteLabel::WriteTorrentHistories, |tx| {
                let entries = std::sync::Arc::clone(&entries);
                Box::pin(async move {
                    // Each run of distinct jobs at once, as each of its
                    // entries one by one would write it.
                    for run in unique_runs(&entries, |(entry, ..)| entry.job_id) {
                        let rows: Vec<(&JobHistoryRow, &CopiedHistoryStatus)> = run
                            .iter()
                            .map(|(entry, status, ..)| (entry, status))
                            .collect();
                        crate::history::persistence::insert_copied_job_histories_tx(tx, &rows)
                            .await?;
                        let lists = run
                            .iter()
                            .map(|(entry, _, _, files, _)| Ok((stored(entry.job_id)?, &files[..])))
                            .collect::<Result<Vec<_>, StateError>>()?;
                        write_histories_files_tx(tx, &lists).await?;
                        let completed: Vec<(i64, Option<&CompletedList>)> = run
                            .iter()
                            .zip(&lists)
                            .map(|((.., completed), (id, _))| (*id, completed.as_deref()))
                            .collect();
                        write_histories_completed_tx(tx, &completed).await?;
                        let retiring: Vec<i64> = run
                            .iter()
                            .zip(&lists)
                            .filter(|((_, _, retires, ..), _)| *retires)
                            .map(|(_, (id, _))| *id)
                            .collect();
                        delete_torrents_tx(tx, &retiring).await?;
                    }
                    // The seam refuses the whole transaction once its rows
                    // are in it, so none of them may be left.
                    #[cfg(any(test, feature = "test-support"))]
                    if HISTORIES_REFUSED.swap(false, std::sync::atomic::Ordering::SeqCst) {
                        return Err(StateError::OutOfSpace(
                            weaver_server_db::persistence::NoRoom::Full,
                        ));
                    }
                    Ok(())
                })
            })
            .await
        })
        .inspect(|()| self.count_history_write())
    }
}

// One torrent's job's history row in a batch's write: the row, the status
// it is written with, whether the torrent `retires` with it, the files it
// lists, and the files it held whole.
pub(crate) type TorrentHistoryWrite = (
    JobHistoryRow,
    CopiedHistoryStatus,
    bool,
    std::sync::Arc<[HistoryFile]>,
    Option<std::sync::Arc<CompletedList>>,
);

// A torrent's job's history row in `tx`, written with `status`, the files
// it lists beside it and those it held whole, and the torrent gone when it
// `retires`.
async fn torrent_history_tx(
    tx: &mut SqlTx<'_>,
    id: i64,
    entry: &JobHistoryRow,
    status: &CopiedHistoryStatus,
    retires: bool,
    files: &[HistoryFile],
    completed: Option<&CompletedList>,
) -> Result<(), StateError> {
    crate::history::persistence::insert_copied_job_history_tx(tx, entry, status).await?;
    write_history_files_tx(tx, id, files).await?;
    write_histories_completed_tx(tx, &[(id, completed)]).await?;
    if retires {
        delete_torrent_tx(tx, id).await?;
    }
    Ok(())
}
