// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The folders a torrent's files leave empty go with them, but never one that
// is there for something else (`SECURITY.md`, "Deletes are narrow"): one the
// settings name, or one another torrent's row names. Which those are is read
// once for a removal, a rename or a move, before its first folder goes.

use std::collections::{BTreeSet, HashSet};
use std::path::Path;

use weaver_server_base::jobs::ids::JobId;
use weaver_server_db::persistence::StateError;
use weaver_server_db::persistence::sql_runtime::{SqlArg, SqlRuntime, max_rows_for_engine};
use weaver_server_disk::store::Location;
use weaver_server_settings::categories::completion_parent;
use weaver_server_settings::categories::queries::CategoriesQueries;
use weaver_server_settings::settings::queries::SettingsInternalQueries;

use super::queries::TorrentDatabase;
use super::relocate::place_key;
use super::service::{Deletion, resolved};

/// The folders in use that the stored settings may leave to their defaults.
#[derive(Debug, Clone, Copy)]
pub struct Roots<'a> {
    /// Where finished downloads go.
    pub complete: &'a Location,
    /// Where jobs work: the intermediate folder.
    pub work: &'a Location,
}

/// The folders that stay however empty they are left.
#[derive(Debug)]
pub enum Protected {
    /// Which they are could not be read: every folder is taken as one.
    All,
    /// These, each by its name folded as a volume may fold it, links and all
    /// resolved.
    These(HashSet<String>),
}

impl Default for Protected {
    fn default() -> Self {
        Self::These(HashSet::new())
    }
}

// The settings that each name a folder.
const FOLDER_SETTINGS: [&str; 7] = [
    "data_dir",
    "intermediate_dir",
    "output_dir",
    "complete_dir",
    "torrent.incomplete_dir",
    "torrent.session_dir",
    "watch_folder.path",
];

// Which of the folders asked about a torrent's row names as one of its
// directories, but for those of torrents leaving them, and those of
// torrents being removed with their files. One probe of each index a folder.
pub const NAMED_SQL: &str = "WITH asked(dir) AS (VALUES {among}) \
     SELECT a.dir AS dir FROM asked a \
      WHERE EXISTS (SELECT 1 FROM torrents t WHERE t.storage_dir = a.dir AND {other}) \
         OR EXISTS (SELECT 1 FROM torrents t WHERE t.files_dir = a.dir AND {other}) \
         OR EXISTS (SELECT 1 FROM torrents t WHERE t.save_path = a.dir AND {other}) \
         OR EXISTS (SELECT 1 FROM torrents t WHERE t.move_to = a.dir AND {other})";

// A torrent that keeps its folders: `{but}`, numbers, are those leaving.
pub const OTHER_SQL: &str =
    "t.job_id NOT IN ({but}) AND (t.retiring IS NULL OR t.retiring <> 'deleted')";

/// [`NAMED_SQL`] for `folders` folders, of torrents other than `but`.
pub fn named_sql(folders: usize, but: &[JobId]) -> String {
    // No job has a number below zero.
    let but = std::iter::once("-1".to_owned())
        .chain(but.iter().map(|job_id| job_id.0.to_string()))
        .collect::<Vec<_>>()
        .join(", ");
    NAMED_SQL
        .replace("{other}", &OTHER_SQL.replace("{but}", &but))
        .replace("{among}", &vec!["({})"; folders].join(", "))
}

impl Protected {
    /// Of the folders that `emptied` may leave empty, and those above them,
    /// the ones that stay. `but` are the torrents leaving them, whose own
    /// rows keep none. For a thread that may block.
    pub fn read<D: TorrentDatabase>(
        db: &D,
        roots: Roots<'_>,
        but: &[JobId],
        emptied: impl IntoIterator<Item = Location>,
    ) -> Self {
        let folders = with_those_above(emptied);
        if folders.is_empty() {
            return Self::default();
        }
        match Self::try_read(db, roots, but, folders) {
            Ok(these) => Self::These(these),
            Err(error) => {
                tracing::warn!(%error, "which folders are in use could not be read; every folder a torrent's files leave empty stays");
                Self::All
            }
        }
    }

    fn try_read<D: TorrentDatabase>(
        db: &D,
        roots: Roots<'_>,
        but: &[JobId],
        folders: BTreeSet<Location>,
    ) -> Result<HashSet<String>, StateError> {
        let mut these = configured(db, roots)?;
        // As the rows may spell them, but for those that stay already.
        let mut asked = BTreeSet::new();
        for folder in folders {
            let found = resolved(&folder);
            if !these.contains(&place_key(&found)) {
                asked.insert(folder.to_string());
                asked.insert(found.to_string());
            }
        }
        for dir in named(db, but, asked.into_iter().collect())? {
            these.insert(place_key(&resolved(&Location::from_text(&dir))));
        }
        Ok(these)
    }

    /// Whether `folder` stays, however empty.
    pub fn keeps(&self, folder: &Location) -> bool {
        match self {
            Self::All => true,
            Self::These(these) => {
                !these.is_empty() && these.contains(&place_key(&resolved(folder)))
            }
        }
    }

    /// Whether `folder`, or a folder in it, stays.
    pub fn keeps_any_in(&self, folder: &Location) -> bool {
        let these = match self {
            Self::All => return true,
            Self::These(these) => these,
        };
        let folder = place_key(&resolved(folder));
        these.iter().any(|kept| {
            kept.strip_prefix(&folder)
                .is_some_and(|rest| rest.is_empty() || rest.starts_with('/'))
        })
    }
}

/// The folders a removal of `deletion` may leave empty.
pub fn emptied_by(deletion: &Deletion) -> impl Iterator<Item = Location> {
    let above = deletion.paths.iter().chain(&deletion.made);
    let own = deletion.dir.iter().chain(&deletion.claimed);
    above
        .filter_map(Location::parent)
        .chain(own.chain(&deletion.download_dir).cloned())
}

// `folders` and every folder above each.
fn with_those_above(folders: impl IntoIterator<Item = Location>) -> BTreeSet<Location> {
    let mut all = BTreeSet::new();
    for folder in folders {
        for at in folder.ancestors() {
            if at.stable_bytes().is_empty() || !all.insert(at) {
                break;
            }
        }
    }
    all
}

// The folders the settings name, as `Protected::These` has them.
fn configured<D: TorrentDatabase>(db: &D, roots: Roots<'_>) -> Result<HashSet<String>, StateError> {
    let settings = db
        .borrow()
        .get_settings(FOLDER_SETTINGS.map(str::to_owned).to_vec())?;
    let categories = db.borrow().list_categories()?;
    let complete = settings
        .get("complete_dir")
        .map_or_else(|| roots.complete.clone(), |dir| Location::from_text(dir));
    let incomplete = settings.get("torrent.incomplete_dir").map(Path::new);
    let mut folders: Vec<Location> = settings
        .values()
        .map(|dir| Location::from_text(dir))
        .collect();
    folders.extend([roots.complete, roots.work].map(Location::clone));
    for category in &categories {
        // One whose name or setting gives no safe folder has none.
        if let Ok(Some(folder)) = category.incomplete.resolve(&category.name, incomplete) {
            folders.push(Location::from_text(&folder.to_string_lossy()));
        }
        let its = std::slice::from_ref(category);
        folders.extend(completion_parent(&complete, its, Some(&category.name)));
    }
    Ok(folders
        .iter()
        .filter(|folder| folder.local_path().is_none_or(Path::is_absolute))
        .map(|folder| place_key(&resolved(folder)))
        .collect())
}

// Those of `folders` that a torrent not among `but` names, one statement
// for each bind-sized chunk of them.
fn named<D: TorrentDatabase>(
    db: &D,
    but: &[JobId],
    folders: Vec<String>,
) -> Result<Vec<String>, StateError> {
    if folders.is_empty() {
        return Ok(Vec::new());
    }
    let db = db.borrow();
    let datastore = db.datastore();
    let but = but.to_vec();
    db.run_sql_blocking_read(async move {
        let mut found = Vec::new();
        // Few enough that a statement of that many rows is taken too.
        let chunk = max_rows_for_engine(datastore.engine(), 1).min(400);
        for chunk in folders.chunks(chunk) {
            let sql = named_sql(chunk.len(), &but);
            let args: Vec<_> = chunk.iter().cloned().map(SqlArg::Text).collect();
            for row in SqlRuntime::fetch_all(datastore.read_exec(), &sql, &args).await? {
                found.push(row.text("dir")?);
            }
        }
        Ok(found)
    })
}
