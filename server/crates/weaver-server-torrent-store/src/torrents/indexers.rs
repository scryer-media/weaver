// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The indexers searched for cross-seeds of the torrents held here, what each
// says it answers, and when which torrent was searched for on it. A row of a
// search goes with its torrent or its indexer, and is what keeps an indexer
// from being asked the same thing again after a restart.

use std::collections::{BTreeMap, HashSet};

use weaver_server_base::jobs::ids::JobId;
use weaver_server_db::persistence::StateError;
use weaver_server_db::persistence::encryption::EncryptionKey;
use weaver_server_db::persistence::sql_runtime::{
    SqlArg, SqlRow, SqlRuntime, SqlTx, max_rows_for_engine, max_rows_for_tx,
};

use super::model::CrossSeedOrigin;
use super::persistence::stored;
use super::queries::{TorrentDatabase, corrupt, count, hash};
use super::sealed::{open_api_key, seal_api_key};
use super::snatches::{forget_origin, forget_origin_tx};

/// The most indexers kept.
pub const MAX_INDEXERS: usize = 100;
// The id last given to an indexer, in the settings table: one that is
// deleted leaves its id to no other.
const LAST_ID_KEY: &str = "cross_seed_last_indexer_id";
/// The most categories one is limited to.
pub const MAX_INDEXER_CATEGORIES: usize = 200;

/// The key an indexer is asked with.
#[derive(Clone, PartialEq, Eq)]
pub enum ApiKey {
    /// It takes none.
    None,
    Open(String),
    /// One is stored that the instance key does not open.
    Sealed,
}

// Never the key itself.
impl std::fmt::Debug for ApiKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::None => "None",
            Self::Open(_) => "Open(..)",
            Self::Sealed => "Sealed",
        })
    }
}

/// An indexer as it is stored.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Indexer {
    pub id: u32,
    /// Another once it is asked elsewhere, or with another key.
    pub generation: i64,
    pub name: String,
    /// Where it is asked: scheme, host, port and path. Never its key.
    pub url: String,
    pub api_key: ApiKey,
    pub enabled: bool,
    /// The categories a search of it is limited to, in order; none for all.
    pub categories: Vec<u32>,
}

impl Indexer {
    pub fn asked(&self) -> AskedIndexer {
        AskedIndexer {
            id: self.id,
            generation: self.generation,
        }
    }
}

/// An indexer as it was when it was asked. What it answered is written only
/// while it is still asked there: nothing is, of one edited or gone.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct AskedIndexer {
    pub id: u32,
    pub generation: i64,
}

impl AskedIndexer {
    fn args(self) -> [SqlArg; 2] {
        [
            SqlArg::I64(i64::from(self.id)),
            SqlArg::I64(self.generation),
        ]
    }
}

/// What an edit makes of an indexer's key.
#[derive(Clone, PartialEq, Eq)]
pub enum KeyEdit {
    Keep,
    Clear,
    Set(String),
}

// Never the key itself.
impl std::fmt::Debug for KeyEdit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Keep => "Keep",
            Self::Clear => "Clear",
            Self::Set(_) => "Set(..)",
        })
    }
}

/// What the operator says of an indexer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexerEdit {
    pub name: String,
    pub url: String,
    pub api_key: KeyEdit,
    pub enabled: bool,
    pub categories: Vec<u32>,
}

/// Which ids a kind of search takes.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SearchIds {
    pub tvdb: bool,
    pub tmdb: bool,
    pub imdb: bool,
    pub tvmaze: bool,
}

/// What an indexer says it answers.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct IndexerCaps {
    pub search: bool,
    pub tv_search: bool,
    pub movie_search: bool,
    pub tv_ids: SearchIds,
    pub movie_ids: SearchIds,
}

/// What was learned of an indexer.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct IndexerState {
    /// Until when it is not asked anything.
    pub snoozed_until: Option<i64>,
    /// When the last pass over the torrents began.
    pub swept_at: Option<i64>,
    /// What it answers, and when it said so.
    pub caps: Option<(i64, IndexerCaps)>,
}

/// A torrent to search for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Searchee {
    pub job_id: JobId,
    pub name: String,
    /// The bytes of all its files but padding.
    pub total: u64,
}

/// When a torrent searched for before is searched for again: it was last at
/// `last_by` or before, and first at `first_from` or after.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SearchAgain {
    pub last_by: i64,
    pub first_from: i64,
}

/// Where a page of those searched for before begins: past this row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SearchedPlace {
    pub last_at: i64,
    pub job_id: JobId,
}

// One whose download ended, that is not on its way out, whose size is known
// and that was not itself made from another's files.
const SEARCHED_FOR: &str = "t.completed_at_ms IS NOT NULL AND t.retiring IS NULL \
        AND t.total_length > 0 \
        AND NOT EXISTS (SELECT 1 FROM torrent_cross_seeds p WHERE p.job_id = t.job_id)";

/// The torrents never searched for on an indexer, in order past one: the
/// torrent, the indexer and the most to read.
pub fn never_searched_sql() -> String {
    format!(
        "SELECT t.job_id AS job_id, t.name AS name, t.total_length AS total_length \
           FROM torrents t \
          WHERE t.job_id > {{}} AND {SEARCHED_FOR} \
            AND NOT EXISTS (SELECT 1 FROM cross_seed_searches s \
                             WHERE s.job_id = t.job_id AND s.indexer_id = {{}}) \
          ORDER BY t.job_id LIMIT {{}}"
    )
}

/// The torrents to search for on an indexer again, those longest ago first:
/// the indexer, the least and the greatest time of the last search, the least
/// of the first, the row to begin past, and the most to read. The last search
/// is never before the first, which bounds the range below.
pub fn search_again_sql() -> String {
    format!(
        "SELECT s.job_id AS job_id, s.last_at AS last_at, t.name AS name, \
                t.total_length AS total_length \
           FROM cross_seed_searches s JOIN torrents t ON t.job_id = s.job_id \
          WHERE s.indexer_id = {{}} AND s.last_at >= {{}} AND s.last_at <= {{}} \
            AND s.first_at >= {{}} AND (s.last_at, s.job_id) > ({{}}, {{}}) \
            AND {SEARCHED_FOR} \
          ORDER BY s.last_at, s.job_id LIMIT {{}}"
    )
}

/// One torrent, when it is to be searched for on an indexer.
pub fn searchee_sql() -> String {
    format!(
        "SELECT t.job_id AS job_id, t.name AS name, t.total_length AS total_length \
           FROM torrents t \
           LEFT JOIN cross_seed_searches s ON s.job_id = t.job_id AND s.indexer_id = {{}} \
          WHERE t.job_id = {{}} AND {SEARCHED_FOR} \
            AND (s.job_id IS NULL OR (s.last_at <= {{}} AND s.first_at >= {{}}))"
    )
}

/// When an indexer was last searched.
pub const LAST_SEARCH_SQL: &str =
    "SELECT MAX(last_at) AS last_at FROM cross_seed_searches WHERE indexer_id = {}";

const INDEXERS_SQL: &str =
    "SELECT id, generation, name, url, api_key, enabled FROM cross_seed_indexers";
const STATE_SQL: &str = "SELECT indexer_id, snoozed_until, swept_at, caps_at, searches_any, \
            searches_tv, searches_movie, tv_tvdbid, tv_tmdbid, tv_imdbid, tv_tvmazeid, \
            movie_tmdbid, movie_imdbid \
      FROM cross_seed_indexer_state";

fn id_of(row: &SqlRow, column: &str) -> Result<u32, StateError> {
    let id = row.i64(column)?;
    u32::try_from(id).map_err(|_| corrupt(column, id))
}

fn searchee_from_row(row: &SqlRow) -> Result<Searchee, StateError> {
    Ok(Searchee {
        job_id: JobId(count(row, "job_id")?),
        name: row.text("name")?,
        total: count(row, "total_length")?,
    })
}

fn state_from_row(row: &SqlRow) -> Result<IndexerState, StateError> {
    let caps = IndexerCaps {
        search: row.bool("searches_any")?,
        tv_search: row.bool("searches_tv")?,
        movie_search: row.bool("searches_movie")?,
        tv_ids: SearchIds {
            tvdb: row.bool("tv_tvdbid")?,
            tmdb: row.bool("tv_tmdbid")?,
            imdb: row.bool("tv_imdbid")?,
            tvmaze: row.bool("tv_tvmazeid")?,
        },
        movie_ids: SearchIds {
            tvdb: false,
            tmdb: row.bool("movie_tmdbid")?,
            imdb: row.bool("movie_imdbid")?,
            tvmaze: false,
        },
    };
    Ok(IndexerState {
        snoozed_until: row.opt_i64("snoozed_until")?,
        swept_at: row.opt_i64("swept_at")?,
        caps: row.opt_i64("caps_at")?.map(|at| (at, caps)),
    })
}

// The key of a stored indexer, opened.
fn key_from(key: Option<&EncryptionKey>, id: u32, stored: Option<String>) -> ApiKey {
    match stored {
        None => ApiKey::None,
        Some(stored) => open_api_key(key, &stored).map_or_else(
            |error| {
                tracing::warn!(indexer_id = id, %error, "an indexer's key does not open");
                ApiKey::Sealed
            },
            ApiKey::Open,
        ),
    }
}

async fn write_categories_tx(
    tx: &mut SqlTx<'_>,
    id: u32,
    categories: &[u32],
) -> Result<(), StateError> {
    for chunk in categories.chunks(max_rows_for_tx(tx, 2)) {
        let values = vec!["({}, {})"; chunk.len()].join(", ");
        let args: Vec<_> = chunk
            .iter()
            .flat_map(|category| [id, *category].map(|value| SqlArg::I64(i64::from(value))))
            .collect();
        tx.execute(
            &format!(
                "INSERT INTO cross_seed_indexer_categories (indexer_id, category) VALUES {values} \
                 ON CONFLICT (indexer_id, category) DO NOTHING"
            ),
            &args,
        )
        .await?;
    }
    Ok(())
}

pub trait CrossSeedIndexers {
    /// Every indexer, by id: at most [`MAX_INDEXERS`].
    fn cross_seed_indexers(&self) -> Result<Vec<Indexer>, StateError>;
    fn cross_seed_indexer(&self, id: u32) -> Result<Option<Indexer>, StateError>;
    /// The id of the one added; None when as many are kept as may be.
    fn add_cross_seed_indexer(&self, new: IndexerEdit) -> Result<Option<u32>, StateError>;
    /// Whether there is one of `id`. One asked elsewhere, or with another
    /// key, is asked anew what it answers, and is not snoozed.
    fn edit_cross_seed_indexer(&self, id: u32, edit: IndexerEdit) -> Result<bool, StateError>;
    /// Whether there was one of `id`: every row of it goes, and the torrents
    /// it found forget which one found them.
    fn delete_cross_seed_indexer(&self, id: u32) -> Result<bool, StateError>;

    /// What was learned of each indexer, by its id.
    fn cross_seed_indexer_states(&self) -> Result<BTreeMap<u32, IndexerState>, StateError>;
    fn cross_seed_indexer_state(&self, id: u32) -> Result<IndexerState, StateError>;
    /// It is not to be asked anything before `until`.
    fn snooze_cross_seed_indexer(
        &self,
        indexer: AskedIndexer,
        until: i64,
    ) -> Result<(), StateError>;
    /// A pass over the torrents began at `at`. A search made later than that
    /// was made by a clock since set back: it counts as made at `at`.
    fn begin_cross_seed_sweep(&self, indexer: AskedIndexer, at: i64) -> Result<(), StateError>;
    /// It said at `at` that it answers `caps`.
    fn keep_cross_seed_caps(
        &self,
        indexer: AskedIndexer,
        caps: IndexerCaps,
        at: i64,
    ) -> Result<(), StateError>;

    /// `job_id`, when it is to be searched for on `indexer`.
    fn cross_seed_searchee(
        &self,
        indexer: u32,
        job_id: JobId,
        again: SearchAgain,
    ) -> Result<Option<Searchee>, StateError>;
    /// At most `limit` torrents never searched for on `indexer`, past
    /// `after`, in order.
    fn cross_seed_never_searched(
        &self,
        indexer: u32,
        after: Option<JobId>,
        limit: usize,
    ) -> Result<Vec<Searchee>, StateError>;
    /// At most `limit` torrents to search for on `indexer` again past
    /// `after`, those longest ago first, each with its place.
    fn cross_seed_search_again(
        &self,
        indexer: u32,
        again: SearchAgain,
        after: Option<SearchedPlace>,
        limit: usize,
    ) -> Result<Vec<(SearchedPlace, Searchee)>, StateError>;
    /// `job_id` was searched for on `indexer` at `at`. Nothing is written of
    /// a torrent or an indexer that is gone.
    fn note_cross_seed_search(
        &self,
        indexer: AskedIndexer,
        job_id: JobId,
        at: i64,
    ) -> Result<(), StateError>;
    /// When a torrent was last searched for on `indexer`.
    fn last_cross_seed_search(&self, indexer: u32) -> Result<Option<i64>, StateError>;

    /// Those of `hashes` a torrent held here has as its v1 hash: one read
    /// per bind-sized chunk.
    fn held_v1_hashes(&self, hashes: &[[u8; 20]]) -> Result<HashSet<[u8; 20]>, StateError>;
}

// Sets `column` of the state of `indexer`, making its row; nothing is
// written of one edited or gone.
fn set_state<T: TorrentDatabase + ?Sized>(
    db: &T,
    indexer: AskedIndexer,
    column: &'static str,
    value: i64,
) -> Result<(), StateError> {
    let datastore = db.borrow().datastore();
    let [id, generation] = indexer.args();
    db.borrow().run_sql_blocking(async move {
        SqlRuntime::execute(
            datastore.write_exec(),
            &format!(
                "INSERT INTO cross_seed_indexer_state (indexer_id, {column}) \
                 SELECT id, CAST({{}} AS BIGINT) FROM cross_seed_indexers \
                  WHERE id = {{}} AND generation = {{}} \
                 ON CONFLICT (indexer_id) DO UPDATE SET {column} = excluded.{column}"
            ),
            &[SqlArg::I64(value), id, generation],
        )
        .await
        .map(drop)
    })
}

fn read_indexers<T: TorrentDatabase + ?Sized>(
    db: &T,
    only: Option<u32>,
) -> Result<Vec<Indexer>, StateError> {
    let key = db.borrow().encryption_key().cloned();
    let datastore = db.borrow().datastore();
    db.borrow().run_sql_blocking_read(async move {
        let (one, of_one, args) = match only {
            Some(id) => (
                " WHERE id = {}",
                " WHERE indexer_id = {}",
                vec![SqlArg::I64(i64::from(id))],
            ),
            None => ("", "", Vec::new()),
        };
        let rows = SqlRuntime::fetch_all(
            datastore.read_exec(),
            &format!("{INDEXERS_SQL}{one} ORDER BY id"),
            &args,
        )
        .await?;
        let mut categories: BTreeMap<u32, Vec<u32>> = BTreeMap::new();
        for row in SqlRuntime::fetch_all(
            datastore.read_exec(),
            &format!(
                "SELECT indexer_id, category FROM cross_seed_indexer_categories{of_one} \
                  ORDER BY indexer_id, category"
            ),
            &args,
        )
        .await?
        {
            categories
                .entry(id_of(&row, "indexer_id")?)
                .or_default()
                .push(id_of(&row, "category")?);
        }
        rows.iter()
            .map(|row| {
                let id = id_of(row, "id")?;
                Ok(Indexer {
                    id,
                    generation: row.i64("generation")?,
                    name: row.text("name")?,
                    url: row.text("url")?,
                    api_key: key_from(key.as_ref(), id, row.opt_text("api_key")?),
                    enabled: row.bool("enabled")?,
                    categories: categories.remove(&id).unwrap_or_default(),
                })
            })
            .collect()
    })
}

impl<T: TorrentDatabase> CrossSeedIndexers for T {
    fn cross_seed_indexers(&self) -> Result<Vec<Indexer>, StateError> {
        read_indexers(self, None)
    }

    fn cross_seed_indexer(&self, id: u32) -> Result<Option<Indexer>, StateError> {
        Ok(read_indexers(self, Some(id))?.pop())
    }

    fn add_cross_seed_indexer(&self, new: IndexerEdit) -> Result<Option<u32>, StateError> {
        let sealed = match &new.api_key {
            KeyEdit::Keep | KeyEdit::Clear => None,
            KeyEdit::Set(key) => Some(seal_api_key(self.borrow().encryption_key(), key)?),
        };
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, "add_cross_seed_indexer", |tx| {
                let (new, sealed) = (new.clone(), sealed.clone());
                Box::pin(async move {
                    let kept = tx
                        .fetch_optional(
                            "SELECT COUNT(*) AS kept, MAX(id) AS last FROM cross_seed_indexers",
                            &[],
                        )
                        .await?;
                    let (kept, last) = match kept {
                        Some(row) => (row.i64("kept")?, row.opt_i64("last")?.unwrap_or(0)),
                        None => (0, 0),
                    };
                    if kept >= MAX_INDEXERS as i64 {
                        return Ok(None);
                    }
                    let given = tx
                        .fetch_optional(
                            "SELECT value FROM settings WHERE key = {}",
                            &[SqlArg::Text(LAST_ID_KEY.to_owned())],
                        )
                        .await?
                        .map(|row| {
                            let value = row.text("value")?;
                            value.parse().map_err(|_| corrupt(LAST_ID_KEY, value))
                        })
                        .transpose()?
                        .unwrap_or(0);
                    let id = last.max(given).saturating_add(1);
                    let id = u32::try_from(id).map_err(|_| corrupt("indexer id", id))?;
                    tx.execute(
                        "INSERT INTO settings (key, value) VALUES ({}, {}) \
                         ON CONFLICT (key) DO UPDATE SET value = excluded.value",
                        &[
                            SqlArg::Text(LAST_ID_KEY.to_owned()),
                            SqlArg::Text(id.to_string()),
                        ],
                    )
                    .await?;
                    tx.execute(
                        "INSERT INTO cross_seed_indexers (id, name, url, api_key, enabled) \
                         VALUES ({}, {}, {}, {}, {})",
                        &[
                            SqlArg::I64(i64::from(id)),
                            SqlArg::Text(new.name),
                            SqlArg::Text(new.url),
                            SqlArg::OptText(sealed),
                            SqlArg::I64(i64::from(new.enabled)),
                        ],
                    )
                    .await?;
                    write_categories_tx(tx, id, &new.categories).await?;
                    Ok(Some(id))
                })
            })
            .await
        })
    }

    fn edit_cross_seed_indexer(&self, id: u32, edit: IndexerEdit) -> Result<bool, StateError> {
        let sealed = match &edit.api_key {
            KeyEdit::Keep => None,
            KeyEdit::Clear => Some(None),
            KeyEdit::Set(key) => Some(Some(seal_api_key(self.borrow().encryption_key(), key)?)),
        };
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, "edit_cross_seed_indexer", |tx| {
                let (edit, sealed) = (edit.clone(), sealed.clone());
                Box::pin(async move {
                    let id_arg = || SqlArg::I64(i64::from(id));
                    let Some(was) = tx
                        .fetch_optional(
                            "SELECT url FROM cross_seed_indexers WHERE id = {}",
                            &[id_arg()],
                        )
                        .await?
                    else {
                        return Ok(false);
                    };
                    let elsewhere = was.text("url")? != edit.url;
                    tx.execute(
                        "UPDATE cross_seed_indexers SET name = {}, url = {}, enabled = {} \
                          WHERE id = {}",
                        &[
                            SqlArg::Text(edit.name),
                            SqlArg::Text(edit.url),
                            SqlArg::I64(i64::from(edit.enabled)),
                            id_arg(),
                        ],
                    )
                    .await?;
                    let rekeyed = sealed.is_some();
                    if let Some(sealed) = sealed {
                        tx.execute(
                            "UPDATE cross_seed_indexers SET api_key = {} WHERE id = {}",
                            &[SqlArg::OptText(sealed), id_arg()],
                        )
                        .await?;
                    }
                    if elsewhere || rekeyed {
                        tx.execute(
                            "UPDATE cross_seed_indexers SET generation = generation + 1 \
                              WHERE id = {}",
                            &[id_arg()],
                        )
                        .await?;
                        tx.execute(
                            "UPDATE cross_seed_indexer_state \
                                SET caps_at = NULL, snoozed_until = NULL WHERE indexer_id = {}",
                            &[id_arg()],
                        )
                        .await?;
                    }
                    tx.execute(
                        "DELETE FROM cross_seed_indexer_categories WHERE indexer_id = {}",
                        &[id_arg()],
                    )
                    .await?;
                    write_categories_tx(tx, id, &edit.categories).await?;
                    Ok(true)
                })
            })
            .await
        })
    }

    fn delete_cross_seed_indexer(&self, id: u32) -> Result<bool, StateError> {
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking(async move {
            forget_origin(&datastore, CrossSeedOrigin::Indexer, id).await?;
            SqlRuntime::run_in_transaction(&datastore, "delete_cross_seed_indexer", |tx| {
                Box::pin(async move {
                    let gone = tx
                        .execute(
                            "DELETE FROM cross_seed_indexers WHERE id = {}",
                            &[SqlArg::I64(i64::from(id))],
                        )
                        .await?;
                    forget_origin_tx(tx, CrossSeedOrigin::Indexer, id).await?;
                    Ok(gone > 0)
                })
            })
            .await
        })
    }

    fn cross_seed_indexer_states(&self) -> Result<BTreeMap<u32, IndexerState>, StateError> {
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            SqlRuntime::fetch_all(datastore.read_exec(), STATE_SQL, &[])
                .await?
                .iter()
                .map(|row| Ok((id_of(row, "indexer_id")?, state_from_row(row)?)))
                .collect()
        })
    }

    fn cross_seed_indexer_state(&self, id: u32) -> Result<IndexerState, StateError> {
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            Ok(SqlRuntime::fetch_optional(
                datastore.read_exec(),
                &format!("{STATE_SQL} WHERE indexer_id = {{}}"),
                &[SqlArg::I64(i64::from(id))],
            )
            .await?
            .as_ref()
            .map(state_from_row)
            .transpose()?
            .unwrap_or_default())
        })
    }

    fn snooze_cross_seed_indexer(
        &self,
        indexer: AskedIndexer,
        until: i64,
    ) -> Result<(), StateError> {
        set_state(self, indexer, "snoozed_until", until)
    }

    fn begin_cross_seed_sweep(&self, indexer: AskedIndexer, at: i64) -> Result<(), StateError> {
        set_state(self, indexer, "swept_at", at)?;
        let at = SqlArg::I64(at);
        let args = [
            at.clone(),
            at.clone(),
            at.clone(),
            SqlArg::I64(i64::from(indexer.id)),
            at,
        ];
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking(async move {
            SqlRuntime::execute(
                datastore.write_exec(),
                "UPDATE cross_seed_searches \
                    SET last_at = {}, first_at = CASE WHEN first_at > {} THEN {} ELSE first_at END \
                  WHERE indexer_id = {} AND last_at > {}",
                &args,
            )
            .await
            .map(drop)
        })
    }

    fn keep_cross_seed_caps(
        &self,
        indexer: AskedIndexer,
        caps: IndexerCaps,
        at: i64,
    ) -> Result<(), StateError> {
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking(async move {
            let flags = [
                ("searches_any", caps.search),
                ("searches_tv", caps.tv_search),
                ("searches_movie", caps.movie_search),
                ("tv_tvdbid", caps.tv_ids.tvdb),
                ("tv_tmdbid", caps.tv_ids.tmdb),
                ("tv_imdbid", caps.tv_ids.imdb),
                ("tv_tvmazeid", caps.tv_ids.tvmaze),
                ("movie_tmdbid", caps.movie_ids.tmdb),
                ("movie_imdbid", caps.movie_ids.imdb),
            ];
            let columns = flags.map(|(column, _)| column).join(", ");
            let values = flags.map(|_| "CAST({} AS BIGINT)").join(", ");
            let sets = flags
                .map(|(column, _)| format!("{column} = excluded.{column}"))
                .join(", ");
            let mut args = vec![SqlArg::I64(at)];
            args.extend(flags.map(|(_, has)| SqlArg::I64(i64::from(has))));
            args.extend(indexer.args());
            SqlRuntime::execute(
                datastore.write_exec(),
                &format!(
                    "INSERT INTO cross_seed_indexer_state (indexer_id, caps_at, {columns}) \
                     SELECT id, CAST({{}} AS BIGINT), {values} \
                       FROM cross_seed_indexers WHERE id = {{}} AND generation = {{}} \
                     ON CONFLICT (indexer_id) DO UPDATE SET caps_at = excluded.caps_at, {sets}"
                ),
                &args,
            )
            .await
            .map(drop)
        })
    }

    fn cross_seed_searchee(
        &self,
        indexer: u32,
        job_id: JobId,
        again: SearchAgain,
    ) -> Result<Option<Searchee>, StateError> {
        let args = [
            SqlArg::I64(i64::from(indexer)),
            SqlArg::I64(stored(job_id.0)?),
            SqlArg::I64(again.last_by),
            SqlArg::I64(again.first_from),
        ];
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            SqlRuntime::fetch_optional(datastore.read_exec(), &searchee_sql(), &args)
                .await?
                .as_ref()
                .map(searchee_from_row)
                .transpose()
        })
    }

    fn cross_seed_never_searched(
        &self,
        indexer: u32,
        after: Option<JobId>,
        limit: usize,
    ) -> Result<Vec<Searchee>, StateError> {
        let args = [
            // Before every torrent: no job id is negative.
            SqlArg::I64(after.map_or(Ok(-1), |after| stored(after.0))?),
            SqlArg::I64(i64::from(indexer)),
            SqlArg::I64(i64::try_from(limit).unwrap_or(i64::MAX)),
        ];
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            SqlRuntime::fetch_all(datastore.read_exec(), &never_searched_sql(), &args)
                .await?
                .iter()
                .map(searchee_from_row)
                .collect()
        })
    }

    fn cross_seed_search_again(
        &self,
        indexer: u32,
        again: SearchAgain,
        after: Option<SearchedPlace>,
        limit: usize,
    ) -> Result<Vec<(SearchedPlace, Searchee)>, StateError> {
        let (last_at, job_id) = match after {
            Some(after) => (after.last_at, stored(after.job_id.0)?),
            None => (i64::MIN, -1),
        };
        let args = [
            SqlArg::I64(i64::from(indexer)),
            SqlArg::I64(again.first_from),
            SqlArg::I64(again.last_by),
            SqlArg::I64(again.first_from),
            SqlArg::I64(last_at),
            SqlArg::I64(job_id),
            SqlArg::I64(i64::try_from(limit).unwrap_or(i64::MAX)),
        ];
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            SqlRuntime::fetch_all(datastore.read_exec(), &search_again_sql(), &args)
                .await?
                .iter()
                .map(|row| {
                    let searchee = searchee_from_row(row)?;
                    let place = SearchedPlace {
                        last_at: row.i64("last_at")?,
                        job_id: searchee.job_id,
                    };
                    Ok((place, searchee))
                })
                .collect()
        })
    }

    fn note_cross_seed_search(
        &self,
        indexer: AskedIndexer,
        job_id: JobId,
        at: i64,
    ) -> Result<(), StateError> {
        let [id, generation] = indexer.args();
        let args = [
            SqlArg::I64(at),
            SqlArg::I64(at),
            SqlArg::I64(stored(job_id.0)?),
            id,
            generation,
        ];
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking(async move {
            SqlRuntime::execute(
                datastore.write_exec(),
                "INSERT INTO cross_seed_searches (job_id, indexer_id, first_at, last_at) \
                 SELECT t.job_id, i.id, CAST({} AS BIGINT), CAST({} AS BIGINT) \
                   FROM torrents t, cross_seed_indexers i \
                  WHERE t.job_id = {} AND i.id = {} AND i.generation = {} \
                 ON CONFLICT (job_id, indexer_id) DO UPDATE SET last_at = excluded.last_at",
                &args,
            )
            .await
            .map(drop)
        })
    }

    fn last_cross_seed_search(&self, indexer: u32) -> Result<Option<i64>, StateError> {
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            SqlRuntime::fetch_optional(
                datastore.read_exec(),
                LAST_SEARCH_SQL,
                &[SqlArg::I64(i64::from(indexer))],
            )
            .await?
            .map_or(Ok(None), |row| row.opt_i64("last_at"))
        })
    }

    fn held_v1_hashes(&self, hashes: &[[u8; 20]]) -> Result<HashSet<[u8; 20]>, StateError> {
        let mut held = HashSet::new();
        if hashes.is_empty() {
            return Ok(held);
        }
        let hashes = hashes.to_vec();
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            for hashes in hashes.chunks(max_rows_for_engine(datastore.engine(), 1)) {
                let args: Vec<_> = hashes
                    .iter()
                    .map(|hash| SqlArg::Bytes(hash.to_vec()))
                    .collect();
                let sql = format!(
                    "SELECT infohash_v1 FROM torrents WHERE infohash_v1 IN ({})",
                    vec!["{}"; hashes.len()].join(", ")
                );
                for row in SqlRuntime::fetch_all(datastore.read_exec(), &sql, &args).await? {
                    held.extend(hash::<20>(&row, "infohash_v1")?);
                }
            }
            Ok(held)
        })
    }
}
