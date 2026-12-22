// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Which complete torrents are of a name. What a torrent's name is compared by
// (`weaver_server_cross_seed::title`) is kept beside it as a digest and
// written with it, so a release that is announced by name is looked up in an
// index.
//
// Torrents stored before there was a key get theirs from one pass after
// start-up, a page at a time. How far it got is kept as the pass of the file
// index keeps its place, under a key of its own. The stored name is all it
// reads.

use weaver_server_base::jobs::ids::JobId;
pub use weaver_server_cross_seed::title::stem;
use weaver_server_cross_seed::title::title_key;
use weaver_server_db::persistence::StateError;
use weaver_server_db::persistence::sql_runtime::{SqlArg, SqlRuntime, SqlTx};
use weaver_server_jobs::jobs::duplicate::short_digest;

use super::file_index::{backfill_place, epoch_seconds, save_place_tx, totals_about};
use super::persistence::update_column_tx;
use super::queries::{TorrentDatabase, count};

// The row of `duplicate_backfill_state` the pass keeps its place in.
pub const TITLE_BACKFILL_KEY: &str = "torrent-title-key/v1";
// The torrents one batch of the pass names.
const TITLE_BACKFILL_PAGE: i64 = 500;

// The page of torrents with no key, past a torrent.
pub const TITLE_BACKFILL_SQL: &str = "SELECT job_id, name FROM torrents \
      WHERE job_id > {} AND title_key IS NULL ORDER BY job_id LIMIT {}";

// The complete torrents of a key that are not on their way out, and those of
// them whose total is within a range.
pub const BY_TITLE_SQL: &str = "SELECT job_id FROM torrents \
      WHERE title_key = {} AND completed_at_ms IS NOT NULL AND retiring IS NULL \
      ORDER BY job_id LIMIT {}";
pub const BY_TITLE_AND_TOTAL_SQL: &str = "SELECT job_id FROM torrents \
      WHERE title_key = {} AND total_length BETWEEN {} AND {} \
        AND completed_at_ms IS NOT NULL AND retiring IS NULL \
      ORDER BY job_id LIMIT {}";

// The key kept for a torrent called `name`; None for a name with no letter or
// digit, which is like no other.
fn key_of(name: &str) -> Option<[u8; 16]> {
    title_key(name).map(|key| short_digest(key.as_bytes()))
}

// The value of the column beside `name`.
pub(super) fn title_arg(name: &str) -> SqlArg {
    SqlArg::OptBytes(key_of(name).map(|key| key.to_vec()))
}

/// Where the pass that keys torrents stored before has got to.
#[derive(Debug)]
pub struct TitleKeyBackfill {
    after: Option<i64>,
    /// The torrents keyed by this pass.
    pub keyed: u64,
}

pub trait TorrentTitleQueries {
    /// At most `limit` complete torrents of the letters and digits of
    /// `name`, and that are of about `size` bytes when it is known.
    fn torrents_titled(
        &self,
        name: &str,
        size: Option<u64>,
        limit: usize,
    ) -> Result<Vec<JobId>, StateError>;
    /// The pass there is still to make; None once one has ended.
    fn title_key_backfill(&self) -> Result<Option<TitleKeyBackfill>, StateError>;
    /// Keys the next page of torrents; whether there may be more.
    fn key_stored_titles(&self, pass: &mut TitleKeyBackfill) -> Result<bool, StateError>;
}

impl<T: TorrentDatabase> TorrentTitleQueries for T {
    fn torrents_titled(
        &self,
        name: &str,
        size: Option<u64>,
        limit: usize,
    ) -> Result<Vec<JobId>, StateError> {
        let Some(key) = key_of(name) else {
            return Ok(Vec::new());
        };
        let mut args = vec![SqlArg::Bytes(key.to_vec())];
        let sql = match size {
            Some(size) => {
                let (least, most) = totals_about(size);
                args.extend([least, most].map(SqlArg::I64));
                BY_TITLE_AND_TOTAL_SQL
            }
            None => BY_TITLE_SQL,
        };
        args.push(SqlArg::I64(i64::try_from(limit).unwrap_or(i64::MAX)));
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            SqlRuntime::fetch_all(datastore.read_exec(), sql, &args)
                .await?
                .iter()
                .map(|row| count(row, "job_id").map(JobId))
                .collect()
        })
    }

    fn title_key_backfill(&self) -> Result<Option<TitleKeyBackfill>, StateError> {
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            Ok(backfill_place(&datastore, TITLE_BACKFILL_KEY)
                .await?
                .map(|after| TitleKeyBackfill { after, keyed: 0 }))
        })
    }

    fn key_stored_titles(&self, pass: &mut TitleKeyBackfill) -> Result<bool, StateError> {
        let (after, now) = (pass.after, epoch_seconds());
        let datastore = self.borrow().datastore();
        // The names are read in the transaction that writes their keys: a
        // magnet's may change at any time.
        let (last, keyed) = self.borrow().run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, "key_stored_torrent_titles", |tx| {
                Box::pin(async move {
                    let hold = match tx {
                        SqlTx::Sqlite(_) => "",
                        SqlTx::Postgres(_) => " FOR NO KEY UPDATE",
                    };
                    let page = tx
                        .fetch_all(
                            &format!("{TITLE_BACKFILL_SQL}{hold}"),
                            &[
                                SqlArg::I64(after.unwrap_or(-1)),
                                SqlArg::I64(TITLE_BACKFILL_PAGE),
                            ],
                        )
                        .await?;
                    let mut keys = Vec::with_capacity(page.len());
                    let mut last = None;
                    for row in &page {
                        let id = row.i64("job_id")?;
                        last = Some(id);
                        if let Some(key) = key_of(&row.text("name")?) {
                            keys.push((id, SqlArg::Bytes(key.to_vec())));
                        }
                    }
                    update_column_tx(tx, "title_key", &keys).await?;
                    let place = last.or(after);
                    save_place_tx(tx, TITLE_BACKFILL_KEY, place, last.is_none(), now).await?;
                    Ok((last, keys.len() as u64))
                })
            })
            .await
        })?;
        pass.keyed += keyed;
        if last.is_some() {
            pass.after = last;
        }
        Ok(last.is_some())
    }
}
