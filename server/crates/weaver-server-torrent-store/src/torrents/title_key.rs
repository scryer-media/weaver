// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Which torrents are of a name. What a torrent's name is compared by
// (`weaver_server_cross_seed::title`) is kept beside it as a digest and
// written with it, so a release that is announced by name is looked up in an
// index. The name of a torrent of one file may end as the file's does, which
// an announce may leave out: such a torrent has a second key, of its name
// without that. Both are written with the rows of the files (`file_index`),
// by an add and by the pass over torrents stored before.

use weaver_server_base::jobs::ids::JobId;
use weaver_server_cross_seed::title::{bare, stem, title_key, whole};
use weaver_server_db::persistence::sql_runtime::{SqlArg, SqlRuntime, SqlTx};
use weaver_server_db::persistence::{StateError, TorrentColumn};
use weaver_server_jobs::jobs::duplicate::short_digest;

use super::file_index::totals_about;
use super::persistence::update_column_tx;
use super::queries::{TorrentDatabase, count};

/// How far the torrents looked for are.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Held {
    /// Their download ended.
    Complete,
    /// It did not end yet.
    Unfinished,
}

/// The torrents that are `held` so and have either of two keys, as either of
/// theirs, and are not on their way out; `sized` ones, those whose total is
/// within a range. Each of the four is a range of an index in order, and they
/// are merged: nothing is sorted.
pub fn by_title_sql(held: Held, sized: bool) -> String {
    let ended = match held {
        Held::Complete => "IS NOT NULL",
        Held::Unfinished => "IS NULL",
    };
    let total = if sized {
        " AND total_length BETWEEN {} AND {}"
    } else {
        ""
    };
    let of = |column| {
        format!(
            "SELECT job_id FROM torrents \
              WHERE {column} = {{}}{total} \
                AND completed_at_ms {ended} AND retiring IS NULL"
        )
    };
    let each = KEYED_BY.map(of).join(" UNION ");
    format!("{each} ORDER BY job_id LIMIT {{}}")
}

// The columns looked in, for the first key and for the second.
const KEYED_BY: [&str; 4] = ["title_key", "title_key_bare", "title_key", "title_key_bare"];

// The key kept for `name`; None for a name with no letter or digit, which is
// like no other.
fn key_of(name: &str) -> Option<[u8; 16]> {
    title_key(name).map(|key| short_digest(key.as_bytes()))
}

/// The values of `title_key` and `title_key_bare` beside `name`, the name of
/// a torrent whose one file is called `only`, when it is of one.
pub fn title_args(name: &str, only: Option<&str>) -> [SqlArg; 2] {
    let bare = only.and_then(|only| bare(name, only));
    [key_of(whole(name)), bare.and_then(key_of)]
        .map(|key| SqlArg::OptBytes(key.map(|key| key.to_vec())))
}

// The keys of each of `torrents`, a torrent's name and its one file's,
// written in `tx`.
pub(super) async fn write_tx(
    tx: &mut SqlTx<'_>,
    torrents: &[(i64, &str, Option<&str>)],
) -> Result<(), StateError> {
    let (whole, bare): (Vec<_>, Vec<_>) = torrents
        .iter()
        .map(|(id, name, only)| {
            let [whole, bare] = title_args(name, *only);
            ((*id, whole), (*id, bare))
        })
        .unzip();
    update_column_tx(tx, "title_key", &whole).await?;
    update_column_tx(tx, "title_key_bare", &bare).await
}

// What to search for a torrent by: `name`, without what it ends in when that
// looks like a file's ending and is its one file's, whose key is `bare`.
pub(super) fn searched_name(name: &str, bare: Option<&[u8]>) -> String {
    let stem = stem(name);
    let of_file = bare.is_some_and(|bare| key_of(stem).is_some_and(|key| key[..] == *bare));
    if of_file { stem } else { whole(name) }.to_owned()
}

pub trait TorrentTitleQueries {
    /// At most `limit` complete torrents of the letters and digits of
    /// `name`, or of those before what it ends in as a file's name does,
    /// theirs with what their one file ends in or without, and that are of
    /// about `size` bytes when it is known.
    fn torrents_titled(
        &self,
        name: &str,
        size: Option<u64>,
        limit: usize,
    ) -> Result<Vec<JobId>, StateError>;
    /// Whether [`Self::torrents_titled`] would have one, were the downloads
    /// under way ended.
    fn unfinished_torrent_titled(&self, name: &str, size: Option<u64>) -> Result<bool, StateError>;
}

fn titled<T: TorrentDatabase + ?Sized>(
    db: &T,
    held: Held,
    name: &str,
    size: Option<u64>,
    limit: usize,
) -> Result<Vec<JobId>, StateError> {
    let Some(whole) = key_of(whole(name)) else {
        return Ok(Vec::new());
    };
    let stem = key_of(stem(name)).unwrap_or(whole);
    let about = size.map(|size| <[i64; 2]>::from(totals_about(size)));
    let mut args = Vec::with_capacity(3 * KEYED_BY.len() + 1);
    for key in [whole, whole, stem, stem] {
        args.push(SqlArg::Bytes(key.to_vec()));
        args.extend(about.into_iter().flatten().map(SqlArg::I64));
    }
    args.push(SqlArg::I64(i64::try_from(limit).unwrap_or(i64::MAX)));
    let sql = by_title_sql(held, about.is_some());
    let datastore = db.borrow().datastore();
    db.borrow().run_sql_blocking_read(async move {
        SqlRuntime::fetch_all(datastore.read_exec(), &sql, &args)
            .await?
            .iter()
            .map(|row| count(row, TorrentColumn::JobId).map(JobId))
            .collect()
    })
}

impl<T: TorrentDatabase> TorrentTitleQueries for T {
    fn torrents_titled(
        &self,
        name: &str,
        size: Option<u64>,
        limit: usize,
    ) -> Result<Vec<JobId>, StateError> {
        titled(self, Held::Complete, name, size, limit)
    }

    fn unfinished_torrent_titled(&self, name: &str, size: Option<u64>) -> Result<bool, StateError> {
        titled(self, Held::Unfinished, name, size, 1).map(|titled| !titled.is_empty())
    }
}
