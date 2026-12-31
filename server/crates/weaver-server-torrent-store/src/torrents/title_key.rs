// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Which torrents are of a name. What a torrent's name is compared by
// (`weaver_server_cross_seed::title`) is kept beside it as a digest and
// written with it, so a release that is announced by name is looked up in an
// index. The name of a torrent of one file may end as the file's does, which
// an announce may leave out: such a torrent has a second key, of its name
// without that. Both are written with the rows of the files (`file_index`),
// by an add and by the pass over torrents stored before.

use std::sync::Arc;

use weaver_server_base::jobs::ids::JobId;
use weaver_server_cross_seed::title::{stem, whole};
use weaver_server_db::persistence::sql_runtime::{SqlArg, SqlRuntime, SqlTx};
use weaver_server_db::persistence::{ReadLabel, StateError, TorrentColumn};
use weaver_server_history::history::cross_seed_sources::key_of;
pub use weaver_server_history::history::cross_seed_sources::title_args;

use super::exclusions::torrent_not_excluded;
use super::file_index::SaidSize;
use super::persistence::update_column_tx;
use super::queries::{TorrentDatabase, count};
use super::snapshot::{BetweenReads, one_snapshot_tx};
use super::usenet_sources::usenet_job_titled_tx;

/// How far the torrents looked for are.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Held {
    /// Their download ended.
    Complete,
    /// It did not end yet.
    Unfinished,
}

/// The torrents that are `held` so and have either of two keys, as either of
/// theirs, and are not on their way out or left out; `sized` ones, those whose total is
/// within a range. Each of the four is a range of an index in order, and they
/// are merged: nothing is sorted.
pub fn by_title_sql(held: Held, sized: bool) -> String {
    let ended = match held {
        Held::Complete => "IS NOT NULL",
        Held::Unfinished => "IS NULL",
    };
    keyed_sql(
        "torrents",
        &format!(
            " AND completed_at_ms {ended} AND retiring IS NULL{}",
            torrent_not_excluded!("torrents")
        ),
        sized,
    )
}

// The jobs of `table` with either of two keys, as either of theirs, that are
// `also` so. Its binds are `keyed_args`.
pub(super) fn keyed_sql(table: &str, also: &str, sized: bool) -> String {
    let total = if sized {
        " AND total_length BETWEEN {} AND {}"
    } else {
        ""
    };
    let of = |column| format!("SELECT job_id FROM {table} WHERE {column} = {{}}{total}{also}");
    let each = KEYED_BY.map(of).join(" UNION ");
    format!("{each} ORDER BY job_id LIMIT {{}}")
}

// The columns looked in, for the first key and for the second.
const KEYED_BY: [&str; 4] = ["title_key", "title_key_bare", "title_key", "title_key_bare"];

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

// What `keyed_sql` binds for what may be called `name` and be of about
// `size`, whether that is a range of it, and `limit`. None for a name that is
// like no other.
pub(super) fn keyed_args(name: &str, size: Option<SaidSize>, limit: usize) -> Option<Vec<SqlArg>> {
    let whole = key_of(whole(name))?;
    let stem = key_of(stem(name)).unwrap_or(whole);
    let about = size.map(|size| <[i64; 2]>::from(size.totals()));
    let mut args = Vec::with_capacity(3 * KEYED_BY.len() + 1);
    for key in [whole, whole, stem, stem] {
        args.push(SqlArg::Bytes(key.to_vec()));
        args.extend(about.into_iter().flatten().map(SqlArg::I64));
    }
    args.push(SqlArg::I64(i64::try_from(limit).unwrap_or(i64::MAX)));
    Some(args)
}

/// At most `limit` torrents that are `held` so and of the letters and digits
/// of `name`, or of those before what it ends in as a file's name does,
/// theirs with what their one file ends in or without, and that are of about
/// `size` when it is known. Read in `tx`.
pub async fn torrents_titled_tx(
    tx: &mut SqlTx<'_>,
    held: Held,
    name: &str,
    size: Option<SaidSize>,
    limit: usize,
) -> Result<Vec<JobId>, StateError> {
    let Some(args) = keyed_args(name, size, limit) else {
        return Ok(Vec::new());
    };
    tx.fetch_all(&by_title_sql(held, size.is_some()), &args)
        .await?
        .iter()
        .map(|row| count(row, TorrentColumn::JobId).map(JobId))
        .collect()
}

/// What is held here that may be of a name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TitleHeld {
    /// A torrent whose download ended, or a finished Usenet job.
    Whole,
    /// No more than torrents whose download did not end yet.
    Unfinished,
    Neither,
}

/// What of `name`, and of about `size` when it is known, is held here;
/// `usenet`, with the finished Usenet jobs. All of it is read in one snapshot,
/// so a torrent whose download ends meanwhile is whole or unfinished, and not
/// missed. `between` is before those unfinished are looked for.
pub fn title_held<T: TorrentDatabase + ?Sized>(
    db: &T,
    name: &str,
    size: Option<SaidSize>,
    usenet: bool,
    between: BetweenReads,
) -> Result<TitleHeld, StateError> {
    let name: Arc<str> = name.into();
    let datastore = db.borrow().datastore();
    db.borrow().run_sql_blocking_read(async move {
        SqlRuntime::run_read_transaction(&datastore, ReadLabel::TorrentTitleHeld, |tx| {
            let (name, between) = (Arc::clone(&name), between.clone());
            Box::pin(async move {
                one_snapshot_tx(tx).await?;
                let ended = torrents_titled_tx(tx, Held::Complete, &name, size, 1).await?;
                if !ended.is_empty() || (usenet && usenet_job_titled_tx(tx, &name, size).await?) {
                    return Ok(TitleHeld::Whole);
                }
                between.pass().await;
                let short = torrents_titled_tx(tx, Held::Unfinished, &name, size, 1).await?;
                Ok(if short.is_empty() {
                    TitleHeld::Neither
                } else {
                    TitleHeld::Unfinished
                })
            })
        })
        .await
    })
}
