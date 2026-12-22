// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Which complete torrents are of a name. What a torrent's name is compared by
// (`weaver_server_cross_seed::title`) is kept beside it as a digest and
// written with it, so a release that is announced by name is looked up in an
// index. The name of a torrent of one file may end as the file's does, which
// is then no part of it: the key is written with the rows of the files
// (`file_index`), by an add and by the pass over torrents stored before.

use weaver_server_base::jobs::ids::JobId;
use weaver_server_cross_seed::title::{held_name, stem, title_key, whole};
use weaver_server_db::persistence::StateError;
use weaver_server_db::persistence::sql_runtime::{SqlArg, SqlRuntime};
use weaver_server_jobs::jobs::duplicate::short_digest;

use super::file_index::totals_about;
use super::queries::{TorrentDatabase, count};

// The complete torrents of a key that are not on their way out, and those of
// them whose total is within a range.
pub const BY_TITLE_SQL: &str = "SELECT job_id FROM torrents \
      WHERE title_key = {} AND completed_at_ms IS NOT NULL AND retiring IS NULL \
      ORDER BY job_id LIMIT {}";
pub const BY_TITLE_AND_TOTAL_SQL: &str = "SELECT job_id FROM torrents \
      WHERE title_key = {} AND total_length BETWEEN {} AND {} \
        AND completed_at_ms IS NOT NULL AND retiring IS NULL \
      ORDER BY job_id LIMIT {}";

// The key kept for `name`; None for a name with no letter or digit, which is
// like no other.
fn key_of(name: &str) -> Option<[u8; 16]> {
    title_key(name).map(|key| short_digest(key.as_bytes()))
}

/// The value of the column beside `name`, the name of a torrent whose one
/// file is called `only`, when it is of one.
pub fn title_arg(name: &str, only: Option<&str>) -> SqlArg {
    SqlArg::OptBytes(key_of(held_name(name, only)).map(|key| key.to_vec()))
}

// What to search for a torrent by: `name` without its ending when that is no
// part of the one its `key` was made of.
pub(super) fn searched_name(name: &str, key: Option<&[u8]>) -> String {
    let is = |name| key.is_some() && key_of(name).as_ref().map(|key| &key[..]) == key;
    let (whole, stem) = (whole(name), stem(name));
    if !is(whole) && is(stem) { stem } else { whole }.to_owned()
}

pub trait TorrentTitleQueries {
    /// At most `limit` complete torrents of the letters and digits of
    /// `name`, or of those before what it ends in as a file's name does, and
    /// that are of about `size` bytes when it is known.
    fn torrents_titled(
        &self,
        name: &str,
        size: Option<u64>,
        limit: usize,
    ) -> Result<Vec<JobId>, StateError>;
}

impl<T: TorrentDatabase> TorrentTitleQueries for T {
    fn torrents_titled(
        &self,
        name: &str,
        size: Option<u64>,
        limit: usize,
    ) -> Result<Vec<JobId>, StateError> {
        let mut keys: Vec<_> = [whole(name), stem(name)]
            .into_iter()
            .filter_map(key_of)
            .collect();
        keys.dedup();
        let (sql, about) = match size {
            Some(size) => {
                let (least, most) = totals_about(size);
                (BY_TITLE_AND_TOTAL_SQL, vec![least, most])
            }
            None => (BY_TITLE_SQL, Vec::new()),
        };
        let most = i64::try_from(limit).unwrap_or(i64::MAX);
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            let mut found = Vec::new();
            for key in keys {
                let mut args = vec![SqlArg::Bytes(key.to_vec())];
                args.extend(about.iter().copied().chain([most]).map(SqlArg::I64));
                for row in SqlRuntime::fetch_all(datastore.read_exec(), sql, &args).await? {
                    found.push(JobId(count(&row, "job_id")?));
                }
            }
            // A torrent has one key, so none is found twice.
            found.sort_unstable();
            found.truncate(limit);
            Ok(found)
        })
    }
}
