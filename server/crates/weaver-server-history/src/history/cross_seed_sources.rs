// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The finished jobs a cross-seed may be made of: each with what its name is
//! compared by and how many bytes its files are, and each file it delivered
//! whole. Written in the transaction that records the job as finished, and
//! only for a caller that names files; gone when the job leaves the history,
//! when its files are deleted or moved away, and when it finishes again.

use weaver_server_base::jobs::ids::JobId;
use weaver_server_cross_seed::title::{bare, title_key, whole};
use weaver_server_db::persistence::StateError;
use weaver_server_db::persistence::sql_runtime::{SqlArg, SqlTx, max_rows_for_tx};
use weaver_server_db::persistence::store_fault::JobStoreFault;
use weaver_server_jobs::jobs::duplicate::short_digest;
use weaver_server_jobs::jobs::stored_word::ClosedWord;

/// What a cross-seed is made of, or is searched for: which of the two a job
/// id is of.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CrossSeedSourceKind {
    /// A torrent that is here.
    Torrent,
    /// A finished Usenet job.
    Usenet,
}

impl CrossSeedSourceKind {
    pub const ALL: [Self; 2] = [Self::Torrent, Self::Usenet];

    pub const fn code(self) -> &'static str {
        match self {
            Self::Torrent => "torrent",
            Self::Usenet => "usenet",
        }
    }

    pub fn of_code(code: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|kind| kind.code() == code)
    }
}

/// What asked for a torrent placed from another's files.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CrossSeedOrigin {
    Operator,
    /// An RSS feed, by its rule that matches items to torrents held here.
    Feed,
    /// A source searched for torrents held here.
    Search,
    /// A program that announced a release over the API.
    Announce,
}

impl CrossSeedOrigin {
    pub const ALL: [Self; 4] = [Self::Operator, Self::Feed, Self::Search, Self::Announce];

    pub const fn code(self) -> &'static str {
        match self {
            Self::Operator => "operator",
            Self::Feed => "feed",
            Self::Search => "search",
            Self::Announce => "announce",
        }
    }

    pub fn of_code(code: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|origin| origin.code() == code)
    }
}

impl ClosedWord for CrossSeedOrigin {
    fn word(self) -> &'static str {
        self.code()
    }

    fn of_word(word: &str) -> Option<Self> {
        Self::of_code(word)
    }
}

/// A file a job delivered whole.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct SourceFile {
    /// Under the job's folder, its parts joined by `/`.
    pub path: String,
    pub length: u64,
}

/// What a name is compared by; None for one with no letter or digit, which
/// is like no other.
pub fn key_of(name: &str) -> Option<[u8; 16]> {
    title_key(name).map(|key| short_digest(key.as_bytes()))
}

/// The values of `title_key` and `title_key_bare` beside `name`, the name of
/// something whose one file is called `only`, when it is of one.
pub fn title_args(name: &str, only: Option<&str>) -> [SqlArg; 2] {
    let bare = only.and_then(|only| bare(name, only));
    [key_of(whole(name)), bare.and_then(key_of)]
        .map(|key| SqlArg::OptBytes(key.map(|key| key.to_vec())))
}

// The last part of the one file of `paths`; None for more than one.
fn only<'a>(mut paths: impl Iterator<Item = &'a str>) -> Option<&'a str> {
    let first = paths.next()?;
    let one = paths.next().is_none();
    one.then(|| first.rsplit('/').next().unwrap_or(first))
}

fn stored(job_id: JobId) -> Result<i64, StateError> {
    i64::try_from(job_id.0).map_err(|_| JobStoreFault::IdTooLarge.into())
}

/// What job `job_id`, called `name`, has for a cross-seed made `files`, in
/// the transaction that records it as finished: nothing for a job with no
/// byte in them. A file longer than the database can say is left out.
pub async fn replace_tx(
    tx: &mut SqlTx<'_>,
    job_id: JobId,
    name: &str,
    files: &[SourceFile],
) -> Result<(), StateError> {
    let id = stored(job_id)?;
    clear_tx(tx, &[id]).await?;
    let mut listed: Vec<(&str, i64)> = files
        .iter()
        .filter_map(|file| Some((file.path.as_str(), i64::try_from(file.length).ok()?)))
        .collect();
    listed.sort_unstable();
    listed.dedup_by_key(|(path, _)| *path);
    let total = listed
        .iter()
        .try_fold(0i64, |total, (_, length)| total.checked_add(*length));
    let Some(total) = total.filter(|total| *total > 0) else {
        return Ok(());
    };
    let [whole, bare] = title_args(name, only(listed.iter().map(|(path, _)| *path)));
    tx.execute(
        "INSERT INTO cross_seed_usenet_jobs (job_id, title_key, title_key_bare, total_length) \
         VALUES ({}, {}, {}, {})",
        &[SqlArg::I64(id), whole, bare, SqlArg::I64(total)],
    )
    .await?;
    let indexed: Vec<_> = (0i64..).zip(listed).collect();
    for chunk in indexed.chunks(max_rows_for_tx(tx, 4)) {
        let values = vec!["({}, {}, {}, {})"; chunk.len()].join(", ");
        let args: Vec<_> = chunk
            .iter()
            .flat_map(|(index, (path, length))| {
                [
                    SqlArg::I64(id),
                    SqlArg::I64(*index),
                    SqlArg::Text((*path).to_owned()),
                    SqlArg::I64(*length),
                ]
            })
            .collect();
        tx.execute(
            &format!(
                "INSERT INTO cross_seed_usenet_files (job_id, file_index, rel_path, length) \
                 VALUES {values}"
            ),
            &args,
        )
        .await?;
    }
    Ok(())
}

/// Takes `ids` from the jobs a cross-seed may be made of, and with each when
/// it was searched for. A torrent of such an id keeps its own searches.
pub async fn clear_tx(tx: &mut SqlTx<'_>, ids: &[i64]) -> Result<(), StateError> {
    let usenet = CrossSeedSourceKind::Usenet.code();
    for chunk in ids.chunks(max_rows_for_tx(tx, 1).saturating_sub(1).max(1)) {
        let among = vec!["{}"; chunk.len()].join(", ");
        let mut args: Vec<_> = chunk.iter().copied().map(SqlArg::I64).collect();
        for table in ["cross_seed_usenet_files", "cross_seed_usenet_jobs"] {
            tx.execute(
                &format!("DELETE FROM {table} WHERE job_id IN ({among})"),
                &args,
            )
            .await?;
        }
        args.push(SqlArg::Text(usenet.to_owned()));
        tx.execute(
            &format!(
                "DELETE FROM cross_seed_searches WHERE job_id IN ({among}) AND subject = {{}}"
            ),
            &args,
        )
        .await?;
    }
    Ok(())
}

/// What job `id` is compared by, now that it is called `name`. Nothing for a
/// job no cross-seed may be made of.
pub async fn rename_tx(tx: &mut SqlTx<'_>, id: i64, name: &str) -> Result<(), StateError> {
    // Two tell one file from more.
    let rows = tx
        .fetch_all(
            "SELECT rel_path FROM cross_seed_usenet_files WHERE job_id = {} \
              ORDER BY file_index LIMIT 2",
            &[SqlArg::I64(id)],
        )
        .await?;
    if rows.is_empty() {
        return Ok(());
    }
    let paths = rows
        .iter()
        .map(|row| row.text("rel_path"))
        .collect::<Result<Vec<_>, _>>()?;
    let [whole, bare] = title_args(name, only(paths.iter().map(String::as_str)));
    tx.execute(
        "UPDATE cross_seed_usenet_jobs SET title_key = {}, title_key_bare = {} WHERE job_id = {}",
        &[whole, bare, SqlArg::I64(id)],
    )
    .await?;
    Ok(())
}
