// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Which of a torrent's files another torrent lists at the same path, as the
// torrent asks before it writes any: two torrents with different content at
// one place would write over each other, and the one that is whole would
// seed what the other wrote.
//
// The other's row says it lists the file, on disk or still to be made. The
// torrent made in place of this one's own files is no such other: it never
// writes them, and what this one writes there is told to it
// (`PartnerFile`).

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::io;

use weaver_server_base::jobs::ids::JobId;
use weaver_server_db::persistence::sql_runtime::{
    SqlArg, SqlRuntime, StoreDatastore, max_rows_for_engine,
};
use weaver_server_db::persistence::{StateError, TorrentColumn};
use weaver_server_disk::store::Location;

use super::file_index::IndexedFile;
use super::model::LinkKind;
use super::persistence::stored;
use super::queries::{TorrentDatabase, count, opt_u64};
use super::shared::shared_paths;

/// It is not known whether another torrent lists a file, so none is written
/// until it is: the write waits as one a disk has no room for does.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("it is not known yet whether another torrent has the files to be written")]
pub struct ListersUnknown;

impl ListersUnknown {
    /// Whether `error` carries it, itself or as what an i/o error was made
    /// from.
    pub fn is_in(error: &anyhow::Error) -> bool {
        super::writes::carried::<Self>(error).is_some()
    }

    /// Whether `error` was made from it.
    pub fn is_io(error: &io::Error) -> bool {
        error.get_ref().is_some_and(|inner| inner.is::<Self>())
    }
}

impl From<ListersUnknown> for io::Error {
    fn from(unknown: ListersUnknown) -> Self {
        Self::new(io::ErrorKind::ResourceBusy, unknown)
    }
}

/// The files of one torrent others list, each by its index.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Listed {
    /// Who lists it, the first added of them.
    pub by: BTreeMap<usize, JobId>,
    /// The same file as the torrents made in place of this one have it.
    pub partners: BTreeMap<usize, Vec<PartnerFile>>,
}

/// A file of a torrent made in place of another one's files.
pub type PartnerFile = IndexedFile;

/// Which of torrent `job_id`'s `files`, each with its path under `dir`,
/// other torrents list. One lookup by the paths, then the rows of the
/// torrents it finds. For a thread that may block.
pub fn listed_by_others<D: TorrentDatabase>(
    db: &D,
    job_id: JobId,
    dir: &Location,
    files: &[(usize, Location)],
) -> Result<Listed, ListersUnknown> {
    let paths: Vec<Location> = files.iter().map(|(_, path)| path.clone()).collect();
    let unknown = |why: &dyn std::fmt::Display| {
        tracing::warn!(
            job_id = job_id.0,
            %why,
            "a torrent writes nothing until it is known who else lists its files"
        );
        ListersUnknown
    };
    let shared = shared_paths(db, job_id, dir, &paths).map_err(|doubt| unknown(&doubt))?;
    let others: BTreeSet<JobId> = shared
        .files()
        .flat_map(|(_, by)| by.iter().map(|other| other.job_id))
        .collect();
    let mut listed = Listed::default();
    if shared.files().next().is_none() {
        return Ok(listed);
    }
    let datastore = db.borrow().datastore();
    let standing = db
        .borrow()
        .run_sql_blocking_read(async move { standings(&datastore, job_id, &others).await })
        .map_err(|error| unknown(&error))?;
    for (at, by) in shared.files() {
        let file = files[at].0;
        if by.is_empty() {
            return Err(unknown(&"another torrent's own files do not read"));
        }
        for other in by {
            match standing.get(&other.job_id) {
                // Gone since the lookup.
                None => {}
                Some(Standing::Going) => {
                    return Err(unknown(&"another torrent that has them is being removed"));
                }
                Some(Standing::Partner) => listed.partners.entry(file).or_default().push(*other),
                Some(Standing::Lists) => {
                    listed
                        .by
                        .entry(file)
                        .and_modify(|first| *first = (*first).min(other.job_id))
                        .or_insert(other.job_id);
                }
            }
        }
    }
    Ok(listed)
}

// What a torrent that lists a file is to the one that asked.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Standing {
    Lists,
    // Being removed, its files left where they are: it lists them no longer
    // once it is gone.
    Going,
    // Made in place of the asking torrent's files.
    Partner,
}

const STANDING_SQL: &str = "SELECT t.job_id AS job_id, t.retiring AS retiring, \
            c.source_job_id AS source_job_id, c.link_kind AS link_kind \
       FROM torrents t LEFT JOIN torrent_cross_seeds c ON c.job_id = t.job_id \
      WHERE t.job_id IN ({among})";

async fn standings(
    datastore: &StoreDatastore,
    asking: JobId,
    others: &BTreeSet<JobId>,
) -> Result<HashMap<JobId, Standing>, StateError> {
    let ids = others
        .iter()
        .map(|other| stored(other.0).map(SqlArg::I64))
        .collect::<Result<Vec<_>, _>>()?;
    let mut found = HashMap::new();
    for ids in ids.chunks(max_rows_for_engine(datastore.engine(), 1)) {
        let sql = STANDING_SQL.replacen("{among}", &vec!["{}"; ids.len()].join(", "), 1);
        for row in SqlRuntime::fetch_all(datastore.read_exec(), &sql, ids).await? {
            let link = row
                .opt_text("link_kind")?
                .and_then(|code| LinkKind::of_code(&code));
            let source = opt_u64(&row, TorrentColumn::SourceJobId)?.map(JobId);
            let standing = if link == Some(LinkKind::InPlace) && source == Some(asking) {
                Standing::Partner
            } else if row.opt_text("retiring")?.is_some() {
                Standing::Going
            } else {
                Standing::Lists
            };
            found.insert(JobId(count(&row, TorrentColumn::JobId)?), standing);
        }
    }
    Ok(found)
}
