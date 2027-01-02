// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Migration 218 is SQL alone: where a torrent's save folder leads, on its
//! row and on the history row it ends in. Rows from before it have none.

use super::i2p_source_kinds_v201::upgraded_from;
use crate::persistence::sql_runtime::{SqlRuntime, StoreDatastore};

/// A torrent and a finished job as 217 held them, the torrent's hash written
/// as the database takes bytes.
pub(crate) fn rows(hash: &str) -> String {
    format!(
        "INSERT INTO torrents (job_id, infohash_v1, name, source, added_at_ms, state, storage_dir)
             VALUES (7, {hash}, 'kept', 'metainfo', 1, 'seeding', '/data/kept');
         INSERT INTO job_history (job_id, name, status, protocol, health, failed_bytes,
                                  created_at, completed_at, output_dir)
             VALUES (8, 'ended', 'complete', 'torrent', 1000, 0, 1, 2, '/data/ended');"
    )
}

/// Both rows stay as they were, with no folder recorded, and a torrent's row
/// takes one.
pub(crate) async fn earlier_rows_have_no_folder_recorded(db: &StoreDatastore) {
    let read = async |sql: &str| {
        let row = SqlRuntime::fetch_all(db.read_exec(), sql, &[])
            .await
            .unwrap()
            .remove(0);
        (
            row.opt_text("dir").unwrap(),
            row.opt_text("leads_to").unwrap(),
        )
    };
    let torrent = "SELECT storage_dir AS dir, resolved_dir AS leads_to FROM torrents";
    assert_eq!(read(torrent).await, (Some("/data/kept".to_owned()), None));
    assert_eq!(
        read("SELECT output_dir AS dir, completed_files_resolved AS leads_to FROM job_history")
            .await,
        (Some("/data/ended".to_owned()), None)
    );
    SqlRuntime::execute(
        db.write_exec(),
        "UPDATE torrents SET resolved_dir = '/mnt/a/kept' WHERE job_id = 7",
        &[],
    )
    .await
    .unwrap();
    assert_eq!(
        read(torrent).await,
        (
            Some("/data/kept".to_owned()),
            Some("/mnt/a/kept".to_owned())
        )
    );
}

#[tokio::test]
async fn an_upgraded_instance_has_no_folder_recorded_for_its_rows() {
    let directory = tempfile::tempdir().unwrap();
    let rows = rows("X'0707070707070707070707070707070707070707'");
    let db = upgraded_from(217, &directory, &rows).await;
    earlier_rows_have_no_folder_recorded(&db.datastore()).await;
}
