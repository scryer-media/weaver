// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The sources searched for cross-seeds of the torrents and the finished Usenet
// jobs held here, how each is asked, and when which of them was searched for
// on it. A row of a search goes with what it was for, in the transaction that
// takes that away, or with its source, and is what keeps a source from being
// asked the same thing again after a restart.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use weaver_server_db::persistence::WriteLabel;

use weaver_server_base::jobs::ids::JobId;
use weaver_server_db::persistence::encryption::EncryptionKey;
use weaver_server_db::persistence::sql_runtime::{
    SqlArg, SqlRow, SqlRuntime, SqlTx, max_rows_for_engine, max_rows_for_tx,
};
use weaver_server_db::persistence::{StateError, TorrentColumn};
use weaver_server_secrets::SecretId;
use weaver_server_secrets::store::secrets_exist_tx;

use super::exclusions::{torrent_not_excluded, usenet_not_excluded};
use super::model::{CrossSeedOrigin, CrossSeedSourceKind};
use super::persistence::stored;
use super::queries::{TorrentDatabase, corrupt, count};
use super::sealed::{open_search_secret, seal_search_secret};
use super::snatches::{forget_origin, forget_origin_tx};
use super::title_key::searched_name;

/// The most search sources kept.
pub const MAX_SEARCH_SOURCES: usize = 100;
// The id last given to a search source, in the settings table: one that is
// deleted leaves its id to no other.
const LAST_ID_KEY: &str = "cross_seed_last_search_source_id";

/// How a search source is asked.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SearchMethod {
    Get,
    Post,
}

impl SearchMethod {
    pub const ALL: [Self; 2] = [Self::Get, Self::Post];

    pub const fn code(self) -> &'static str {
        match self {
            Self::Get => "get",
            Self::Post => "post",
        }
    }

    pub fn of_code(code: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|method| method.code() == code)
    }
}

/// The secret a search source is asked with.
#[derive(Clone, PartialEq, Eq)]
pub enum SourceSecret {
    /// It takes none.
    None,
    Open(String),
    /// One is stored that the instance key does not open.
    Sealed,
}

// Never the secret itself.
impl std::fmt::Debug for SourceSecret {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::None => "None",
            Self::Open(_) => "Open(..)",
            Self::Sealed => "Sealed",
        })
    }
}

/// A header a search source is asked with: its value is a template.
#[derive(Clone, PartialEq, Eq)]
pub struct SearchHeader {
    pub name: String,
    pub value: String,
}

// The name alone: the operator may have written a secret in the value.
impl std::fmt::Debug for SearchHeader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SearchHeader")
            .field("name", &self.name)
            .finish_non_exhaustive()
    }
}

/// What a request to a search source is made of beside its method and URL.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct SearchParts {
    /// Another once the source is asked another way: as its
    /// [`SearchSource::generation`].
    pub generation: i64,
    /// In the operator's order.
    pub headers: Vec<SearchHeader>,
    /// A template; None sends none.
    pub body: Option<String>,
}

// Never the body.
impl std::fmt::Debug for SearchParts {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SearchParts")
            .field("generation", &self.generation)
            .field("headers", &self.headers)
            .field("body", &self.body.is_some())
            .finish()
    }
}

/// A search source as it is stored, but for its [`SearchParts`].
#[derive(Clone, PartialEq, Eq)]
pub struct SearchSource {
    pub id: u32,
    /// Another once it is asked another way, or with another secret.
    pub generation: i64,
    pub name: String,
    pub method: SearchMethod,
    /// Where it is asked: a template past its host and port.
    pub url: String,
    pub secret: SourceSecret,
    pub enabled: bool,
}

// Never the URL: the operator may have written a secret in it.
impl std::fmt::Debug for SearchSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SearchSource")
            .field("id", &self.id)
            .field("generation", &self.generation)
            .field("name", &self.name)
            .field("method", &self.method)
            .field("secret", &self.secret)
            .field("enabled", &self.enabled)
            .finish_non_exhaustive()
    }
}

impl SearchSource {
    pub fn asked(&self) -> AskedSource {
        AskedSource {
            id: self.id,
            generation: self.generation,
        }
    }
}

/// A search source as it was when it was asked. What it answered is written
/// only while it is still asked so: nothing is, of one edited or gone.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct AskedSource {
    pub id: u32,
    pub generation: i64,
}

impl AskedSource {
    fn args(self) -> [SqlArg; 2] {
        [
            SqlArg::I64(i64::from(self.id)),
            SqlArg::I64(self.generation),
        ]
    }
}

/// What an edit makes of a search source's secret.
#[derive(Clone, PartialEq, Eq)]
pub enum SecretEdit {
    Keep,
    Clear,
    Set(String),
}

// Never the secret itself.
impl std::fmt::Debug for SecretEdit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Keep => "Keep",
            Self::Clear => "Clear",
            Self::Set(_) => "Set(..)",
        })
    }
}

/// What the operator says of a search source.
#[derive(Clone, PartialEq, Eq)]
pub struct SearchSourceEdit {
    pub name: String,
    pub enabled: bool,
    pub method: SearchMethod,
    pub url: String,
    pub headers: Vec<SearchHeader>,
    pub body: Option<String>,
    pub secret: SecretEdit,
    /// Whether the request holds the secret: it is not saved without one.
    pub needs_secret: bool,
    /// The named secrets its URL, headers and body link, each once.
    pub linked: Vec<SecretId>,
}

/// What came of adding a search source.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AddedSource {
    /// It has this id.
    Added(u32),
    /// As many are kept as may be.
    Full,
    /// Its request holds a secret, and none is given.
    NoSecret,
    /// It links a named secret that is gone.
    LinkedGone,
}

/// What came of an edit of a search source.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EditedSource {
    Edited,
    /// There is none of that id.
    Gone,
    /// Its request holds a secret, and none is given or stored.
    NoSecret,
    /// It links a named secret that is gone.
    LinkedGone,
}

/// Why a search source gave no answer, as it is kept.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SearchFault {
    /// Its stored secret does not open.
    SecretSealed,
    /// Its request holds a secret, and none is stored.
    SecretMissing,
    /// It said that too much was asked of it.
    RateLimited,
    /// The cross-seed search route was closed or down.
    NoRoute,
    /// The routes were being changed.
    RoutesChanging,
    /// Its name did not resolve.
    Resolve,
    AddressRefused,
    Tls,
    TimedOut,
    /// It could not be reached, or broke off.
    Connection,
    /// Its request, or an address it redirects to, is not one to make.
    Url,
    /// It, or an address it redirects to, is an I2P host, and the route
    /// does not end at an I2P proxy.
    I2pHostOffI2p,
    /// The route ends at an I2P proxy, and it, or an address it redirects
    /// to, is no I2P host.
    OtherHostOnI2p,
    /// It, or an address it redirects to, is an I2P host asked over https.
    HttpsOnI2p,
    /// The secret is wrong, or may not do this.
    Unauthorized,
    /// It answered with an HTTP error, of this status when it is known.
    Status(Option<u16>),
    TooLarge,
    /// Its answer lists too many results.
    TooMany,
    /// Its answer is not a feed.
    Malformed,
    /// Its answer could not be gone through.
    Unread,
    /// It answered with an error of its own.
    Refused,
    /// A code this build does not know.
    Unknown,
}

impl SearchFault {
    pub const ALL: [Self; 22] = [
        Self::SecretSealed,
        Self::SecretMissing,
        Self::RateLimited,
        Self::NoRoute,
        Self::RoutesChanging,
        Self::Resolve,
        Self::AddressRefused,
        Self::Tls,
        Self::TimedOut,
        Self::Connection,
        Self::Url,
        Self::I2pHostOffI2p,
        Self::OtherHostOnI2p,
        Self::HttpsOnI2p,
        Self::Unauthorized,
        Self::Status(None),
        Self::TooLarge,
        Self::TooMany,
        Self::Malformed,
        Self::Unread,
        Self::Refused,
        Self::Unknown,
    ];

    pub const fn code(self) -> &'static str {
        match self {
            Self::SecretSealed => "secret_sealed",
            Self::SecretMissing => "secret_missing",
            Self::RateLimited => "rate_limited",
            Self::NoRoute => "no_route",
            Self::RoutesChanging => "routes_changing",
            Self::Resolve => "resolve",
            Self::AddressRefused => "address_refused",
            Self::Tls => "tls",
            Self::TimedOut => "timed_out",
            Self::Connection => "connection",
            Self::Url => "url",
            Self::I2pHostOffI2p => "i2p_host_off_i2p",
            Self::OtherHostOnI2p => "other_host_on_i2p",
            Self::HttpsOnI2p => "https_on_i2p",
            Self::Unauthorized => "unauthorized",
            Self::Status(_) => "status",
            Self::TooLarge => "too_large",
            Self::TooMany => "too_many",
            Self::Malformed => "malformed",
            Self::Unread => "unread",
            Self::Refused => "refused",
            Self::Unknown => "unknown",
        }
    }

    /// The fault of `code`, and of `status` when it is an HTTP one.
    pub fn of_code(code: &str, status: Option<u16>) -> Self {
        match Self::ALL.into_iter().find(|fault| fault.code() == code) {
            Some(Self::Status(_)) => Self::Status(status),
            Some(fault) => fault,
            None => Self::Unknown,
        }
    }

    const fn status(self) -> Option<u16> {
        match self {
            Self::Status(status) => status,
            Self::SecretSealed
            | Self::SecretMissing
            | Self::RateLimited
            | Self::NoRoute
            | Self::RoutesChanging
            | Self::Resolve
            | Self::AddressRefused
            | Self::Tls
            | Self::TimedOut
            | Self::Connection
            | Self::Url
            | Self::I2pHostOffI2p
            | Self::OtherHostOnI2p
            | Self::HttpsOnI2p
            | Self::Unauthorized
            | Self::TooLarge
            | Self::TooMany
            | Self::Malformed
            | Self::Unread
            | Self::Refused
            | Self::Unknown => None,
        }
    }
}

/// The last time a search source gave no answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LastFault {
    pub fault: SearchFault,
    pub at: i64,
}

/// What was learned of a search source.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SearchSourceState {
    /// Until when it is not asked anything.
    pub snoozed_until: Option<i64>,
    /// When the last pass over the torrents began.
    pub swept_at: Option<i64>,
    /// Kept until the source is asked another way.
    pub last_fault: Option<LastFault>,
}

/// A torrent or a finished Usenet job to search for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Searchee {
    pub job_id: JobId,
    pub kind: CrossSeedSourceKind,
    /// What to search for it by: its name, without its ending when it is of
    /// one file and named as the file is.
    pub name: String,
    /// The bytes of all its files but padding.
    pub total: u64,
}

/// A job that is searched for, and the sources it is due on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DueOn {
    pub kind: CrossSeedSourceKind,
    pub sources: BTreeSet<u32>,
}

/// When what was searched for before is searched for again: it was last at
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

// One whose download ended, that is not on its way out or left out, whose size
// is known and that was not itself made from another's files.
const SEARCHED_FOR: &str = concat!(
    "t.completed_at_ms IS NOT NULL AND t.retiring IS NULL \
        AND t.total_length > 0 \
        AND NOT EXISTS (SELECT 1 FROM torrent_cross_seeds p WHERE p.job_id = t.job_id)",
    torrent_not_excluded!("t")
);
// The same of a finished Usenet job.
const JOB_SEARCHED_FOR: &str = usenet_not_excluded!("j");

// What a searchee's row says of a torrent `t`, and of a finished Usenet job
// `j` with its history row `h`.
const TORRENT: &str = CrossSeedSourceKind::Torrent.code();
const USENET: &str = CrossSeedSourceKind::Usenet.code();
const OF_TORRENT: &str = "t.job_id AS job_id, t.name AS name, \
        t.title_key_bare AS title_key_bare, t.total_length AS total_length";
const OF_USENET_JOB: &str = "j.job_id AS job_id, h.name AS name, \
        j.title_key_bare AS title_key_bare, j.total_length AS total_length";

/// What was never searched for on a source, in order past a job, torrents and
/// with `usenet` finished Usenet jobs too: the job and the source, those of
/// the second kind again, and the most to read. Each kind is read in the
/// order of its key, and the two are merged: nothing is sorted.
pub fn never_searched_sql(usenet: bool) -> String {
    let torrents = format!(
        "SELECT {OF_TORRENT}, '{TORRENT}' AS subject FROM torrents t \
          WHERE t.job_id > {{}} AND {SEARCHED_FOR} \
            AND NOT EXISTS (SELECT 1 FROM cross_seed_searches s \
                             WHERE s.job_id = t.job_id AND s.subject = '{TORRENT}' \
                               AND s.search_source_id = {{}})"
    );
    let jobs = if usenet {
        format!(
            " UNION ALL SELECT {OF_USENET_JOB}, '{USENET}' AS subject \
                FROM cross_seed_usenet_jobs j JOIN job_history h ON h.job_id = j.job_id \
               WHERE j.job_id > {{}}{JOB_SEARCHED_FOR} \
                 AND NOT EXISTS (SELECT 1 FROM cross_seed_searches s \
                                  WHERE s.job_id = j.job_id AND s.subject = '{USENET}' \
                                    AND s.search_source_id = {{}})"
        )
    } else {
        String::new()
    };
    format!("{torrents}{jobs} ORDER BY job_id LIMIT {{}}")
}

/// What to search for on a source again, that longest ago first, torrents and
/// with `usenet` finished Usenet jobs too: the source, the least and the
/// greatest time of the last search, the least of the first, the row to begin
/// past, and the most to read. The last search is never before the first,
/// which bounds the range below.
pub fn search_again_sql(usenet: bool) -> String {
    let (of, from) = if usenet {
        (
            "s.job_id AS job_id, COALESCE(t.name, h.name) AS name, \
             COALESCE(t.title_key_bare, j.title_key_bare) AS title_key_bare, \
             COALESCE(t.total_length, j.total_length) AS total_length"
                .to_owned(),
            format!(
                "LEFT JOIN torrents t \
                    ON t.job_id = s.job_id AND s.subject = '{TORRENT}' AND {SEARCHED_FOR} \
                 LEFT JOIN cross_seed_usenet_jobs j \
                    ON j.job_id = s.job_id AND s.subject = '{USENET}'{JOB_SEARCHED_FOR} \
                 LEFT JOIN job_history h ON h.job_id = j.job_id \
                 WHERE (t.job_id IS NOT NULL OR h.job_id IS NOT NULL)"
            ),
        )
    } else {
        (
            OF_TORRENT.to_owned(),
            format!(
                "JOIN torrents t ON t.job_id = s.job_id \
                 WHERE s.subject = '{TORRENT}' AND {SEARCHED_FOR}"
            ),
        )
    };
    format!(
        "SELECT {of}, s.subject AS subject, s.last_at AS last_at FROM cross_seed_searches s {from} \
            AND s.search_source_id = {{}} AND s.last_at >= {{}} AND s.last_at <= {{}} \
            AND s.first_at >= {{}} AND (s.last_at, s.job_id) > ({{}}, {{}}) \
          ORDER BY s.last_at, s.job_id LIMIT {{}}"
    )
}

/// One torrent or finished Usenet job, when it is to be searched for on a
/// source.
pub fn searchee_sql(kind: CrossSeedSourceKind) -> String {
    let (of, from, subject) = match kind {
        CrossSeedSourceKind::Torrent => (OF_TORRENT, "torrents t", "t.job_id"),
        CrossSeedSourceKind::Usenet => (
            OF_USENET_JOB,
            "cross_seed_usenet_jobs j JOIN job_history h ON h.job_id = j.job_id",
            "j.job_id",
        ),
    };
    let code = kind.code();
    let also = match kind {
        CrossSeedSourceKind::Torrent => format!(" AND {SEARCHED_FOR}"),
        CrossSeedSourceKind::Usenet => JOB_SEARCHED_FOR.to_owned(),
    };
    format!(
        "SELECT {of}, '{code}' AS subject FROM {from} \
           LEFT JOIN cross_seed_searches s \
             ON s.job_id = {subject} AND s.subject = '{code}' AND s.search_source_id = {{}} \
          WHERE {subject} = {{}}{also} \
            AND (s.job_id IS NULL OR (s.last_at <= {{}} AND s.first_at >= {{}}))"
    )
}

/// What a job is searched for as, when it is at all, and the sources it is due
/// to be searched for on, each in a row: with one row and no source, it is due
/// on none. The job twice, the job, and as in `searchee_sql` the greatest time
/// of the last search and the least of the first.
pub fn due_on_sql() -> String {
    format!(
        "SELECT o.subject AS subject, x.id AS search_source_id FROM ( \
             SELECT '{TORRENT}' AS subject FROM torrents t \
              WHERE t.job_id = {{}} AND {SEARCHED_FOR} \
             UNION ALL \
             SELECT '{USENET}' AS subject FROM cross_seed_usenet_jobs j \
              WHERE j.job_id = {{}}{JOB_SEARCHED_FOR}) o \
           LEFT JOIN cross_seed_search_sources x \
             ON NOT EXISTS (SELECT 1 FROM cross_seed_searches s \
                             WHERE s.job_id = {{}} AND s.subject = o.subject \
                               AND s.search_source_id = x.id \
                               AND (s.last_at > {{}} OR s.first_at < {{}}))"
    )
}

/// When each source was last searched: the last row of its range of an index
/// each, however many torrents were searched for on it.
pub const LAST_SEARCHES_SQL: &str = "SELECT id AS search_source_id, \
            (SELECT MAX(s.last_at) FROM cross_seed_searches s \
              WHERE s.search_source_id = cross_seed_search_sources.id) AS last_at \
      FROM cross_seed_search_sources";

const SOURCES_SQL: &str = "SELECT id, generation, name, method, url, secret, enabled \
      FROM cross_seed_search_sources";
const STATE_SQL: &str = "SELECT search_source_id, snoozed_until, swept_at, fault, \
            fault_status, fault_at \
      FROM cross_seed_search_source_state";
const LINKED_SQL: &str = "SELECT secret_id FROM search_source_secrets WHERE search_source_id = {}";
// A source that links none is one row, with no secret in it.
const ASKED_WITH_SQL: &str = "SELECT s.url, l.secret_id \
      FROM cross_seed_search_sources s \
      LEFT JOIN search_source_secrets l ON l.search_source_id = s.id \
      WHERE s.id = {}";
// The position a source's body is read at, before its headers.
const BODY_POSITION: i64 = -1;

fn id_of(row: &SqlRow, column: TorrentColumn) -> Result<u32, StateError> {
    let id = row.i64(column.as_str())?;
    u32::try_from(id).map_err(|_| corrupt(column, id))
}

fn subject_of(row: &SqlRow) -> Result<CrossSeedSourceKind, StateError> {
    let kind = row.text(TorrentColumn::SearchSubject.as_str())?;
    CrossSeedSourceKind::of_code(&kind).ok_or_else(|| corrupt(TorrentColumn::SearchSubject, kind))
}

fn searchee_from_row(row: &SqlRow) -> Result<Searchee, StateError> {
    Ok(Searchee {
        job_id: JobId(count(row, TorrentColumn::JobId)?),
        kind: subject_of(row)?,
        name: searched_name(
            &row.text("name")?,
            row.opt_bytes("title_key_bare")?.as_deref(),
        ),
        total: count(row, TorrentColumn::TotalLength)?,
    })
}

fn state_from_row(row: &SqlRow) -> Result<SearchSourceState, StateError> {
    Ok(SearchSourceState {
        snoozed_until: row.opt_i64("snoozed_until")?,
        swept_at: row.opt_i64("swept_at")?,
        last_fault: row
            .opt_text("fault")?
            .zip(row.opt_i64("fault_at")?)
            .map(|(code, at)| {
                let status = row.opt_i64("fault_status")?;
                let status = status.and_then(|status| u16::try_from(status).ok());
                Ok::<_, StateError>(LastFault {
                    fault: SearchFault::of_code(&code, status),
                    at,
                })
            })
            .transpose()?,
    })
}

// The secret of a stored search source, opened.
fn secret_from(key: Option<&EncryptionKey>, id: u32, stored: Option<String>) -> SourceSecret {
    match stored {
        None => SourceSecret::None,
        Some(stored) => open_search_secret(key, &stored).map_or_else(
            |error| {
                tracing::warn!(search_source_id = id, %error, "a search source's secret does not open");
                SourceSecret::Sealed
            },
            SourceSecret::Open,
        ),
    }
}

fn source_from_row(row: &SqlRow, key: Option<&EncryptionKey>) -> Result<SearchSource, StateError> {
    let id = id_of(row, TorrentColumn::Id)?;
    let method = row.text(TorrentColumn::SearchMethod.as_str())?;
    Ok(SearchSource {
        id,
        generation: row.i64("generation")?,
        name: row.text("name")?,
        method: SearchMethod::of_code(&method)
            .ok_or_else(|| corrupt(TorrentColumn::SearchMethod, method))?,
        url: row.text("url")?,
        secret: secret_from(key, id, row.opt_text("secret")?),
        enabled: row.bool("enabled")?,
    })
}

async fn write_headers_tx(
    tx: &mut SqlTx<'_>,
    id: u32,
    headers: Vec<SearchHeader>,
) -> Result<(), StateError> {
    let rows: Vec<_> = (0_i64..).zip(headers).collect();
    for chunk in rows.chunks(max_rows_for_tx(tx, 4)) {
        let values = vec!["({}, {}, {}, {})"; chunk.len()].join(", ");
        let args: Vec<_> = chunk
            .iter()
            .flat_map(|(position, header)| {
                [
                    SqlArg::I64(i64::from(id)),
                    SqlArg::I64(*position),
                    SqlArg::Text(header.name.clone()),
                    SqlArg::Text(header.value.clone()),
                ]
            })
            .collect();
        tx.execute(
            &format!(
                "INSERT INTO cross_seed_search_source_headers \
                    (search_source_id, position, name, value) VALUES {values}"
            ),
            &args,
        )
        .await?;
    }
    Ok(())
}

async fn headers_tx(tx: &mut SqlTx<'_>, id: u32) -> Result<Vec<SearchHeader>, StateError> {
    tx.fetch_all(
        "SELECT name, value FROM cross_seed_search_source_headers \
          WHERE search_source_id = {} ORDER BY position",
        &[SqlArg::I64(i64::from(id))],
    )
    .await?
    .iter()
    .map(|row| {
        Ok(SearchHeader {
            name: row.text("name")?,
            value: row.text("value")?,
        })
    })
    .collect()
}

async fn linked_tx(tx: &mut SqlTx<'_>, id: u32) -> Result<BTreeSet<SecretId>, StateError> {
    tx.fetch_all(LINKED_SQL, &[SqlArg::I64(i64::from(id))])
        .await?
        .iter()
        .map(|row| Ok(SecretId::new(row.text("secret_id")?)))
        .collect()
}

async fn write_linked_tx(
    tx: &mut SqlTx<'_>,
    id: u32,
    linked: &BTreeSet<SecretId>,
) -> Result<(), StateError> {
    let linked: Vec<_> = linked.iter().collect();
    for chunk in linked.chunks(max_rows_for_tx(tx, 2)) {
        let values = vec!["({}, {})"; chunk.len()].join(", ");
        let args: Vec<_> = chunk
            .iter()
            .flat_map(|secret| {
                [
                    SqlArg::I64(i64::from(id)),
                    SqlArg::Text(secret.as_str().to_owned()),
                ]
            })
            .collect();
        tx.execute(
            &format!(
                "INSERT INTO search_source_secrets (search_source_id, secret_id) VALUES {values}"
            ),
            &args,
        )
        .await?;
    }
    Ok(())
}

// Whether every one of `linked` is there.
async fn are_there_tx<'a>(
    tx: &mut SqlTx<'_>,
    linked: impl Iterator<Item = &'a SecretId>,
) -> Result<bool, StateError> {
    let ids: Vec<_> = linked.map(|id| id.as_str().to_owned()).collect();
    secrets_exist_tx(tx, &ids).await
}

/// Where a search source is asked, and the named secrets it is asked with.
#[derive(Clone, PartialEq, Eq)]
pub struct LinkedSource {
    /// As it is stored. A secret may have been written in it.
    pub url: String,
    pub secrets: BTreeSet<SecretId>,
}

pub trait CrossSeedSearchSources {
    /// Every search source, by id: at most [`MAX_SEARCH_SOURCES`].
    fn cross_seed_search_sources(&self) -> Result<Vec<SearchSource>, StateError>;
    fn cross_seed_search_source(&self, id: u32) -> Result<Option<SearchSource>, StateError>;
    /// The headers and the body of each of `ids` that is there, by its id:
    /// one read, of at most [`MAX_SEARCH_SOURCES`].
    fn cross_seed_search_parts(
        &self,
        ids: &[u32],
    ) -> Result<BTreeMap<u32, SearchParts>, StateError>;
    /// Where the search source `id` is asked and the named secrets it links,
    /// in one read; none for one that is gone.
    fn cross_seed_search_source_linked(&self, id: u32) -> Result<Option<LinkedSource>, StateError>;
    fn add_cross_seed_search_source(
        &self,
        new: SearchSourceEdit,
    ) -> Result<AddedSource, StateError>;
    /// One asked another way, or with another secret, is asked anew: it is
    /// not snoozed, and its last fault is forgotten.
    fn edit_cross_seed_search_source(
        &self,
        id: u32,
        edit: SearchSourceEdit,
    ) -> Result<EditedSource, StateError>;
    /// Whether there was one of `id`: every row of it goes, and the torrents
    /// it found forget which one found them.
    fn delete_cross_seed_search_source(&self, id: u32) -> Result<bool, StateError>;

    /// What was learned of each search source, by its id.
    fn cross_seed_search_source_states(
        &self,
    ) -> Result<BTreeMap<u32, SearchSourceState>, StateError>;
    fn cross_seed_search_source_state(&self, id: u32) -> Result<SearchSourceState, StateError>;
    /// It is not to be asked anything before `until`.
    fn snooze_cross_seed_search_source(
        &self,
        source: AskedSource,
        until: i64,
    ) -> Result<(), StateError>;
    /// It gave no answer at `at`, for `fault`.
    fn note_cross_seed_search_fault(
        &self,
        source: AskedSource,
        fault: SearchFault,
        at: i64,
    ) -> Result<(), StateError>;
    /// A pass over the torrents began at `at`. A search made later than that
    /// was made by a clock since set back: it counts as made at `at`.
    fn begin_cross_seed_sweep(&self, source: AskedSource, at: i64) -> Result<(), StateError>;

    /// `job_id`, when it is to be searched for on `source`.
    fn cross_seed_searchee(
        &self,
        source: u32,
        kind: CrossSeedSourceKind,
        job_id: JobId,
        again: SearchAgain,
    ) -> Result<Option<Searchee>, StateError>;
    /// What `job_id` is searched for as, when it is at all, and the sources
    /// it is due to be searched for on: one read.
    fn cross_seed_search_due_on(
        &self,
        job_id: JobId,
        again: SearchAgain,
    ) -> Result<Option<DueOn>, StateError>;
    /// At most `limit` torrents never searched for on `source`, past
    /// `after`, in order.
    fn cross_seed_never_searched(
        &self,
        source: u32,
        usenet: bool,
        after: Option<JobId>,
        limit: usize,
    ) -> Result<Vec<Searchee>, StateError>;
    /// At most `limit` torrents to search for on `source` again past
    /// `after`, those longest ago first, each with its place.
    fn cross_seed_search_again(
        &self,
        source: u32,
        usenet: bool,
        again: SearchAgain,
        after: Option<SearchedPlace>,
        limit: usize,
    ) -> Result<Vec<(SearchedPlace, Searchee)>, StateError>;
    /// `job_id` was searched for on `source` at `at`. Nothing is written of
    /// a torrent or a source that is gone.
    fn note_cross_seed_search(
        &self,
        source: AskedSource,
        kind: CrossSeedSourceKind,
        job_id: JobId,
        at: i64,
    ) -> Result<(), StateError>;
    /// When a torrent was last searched for on each source, by its id, for
    /// one searched at all: one read.
    fn last_cross_seed_searches(&self) -> Result<BTreeMap<u32, i64>, StateError>;

    /// Those of `hashes` a torrent held here has as its v1 hash, or as the
    /// first of its v2 hash, as a v2 one is told in as many bytes: one read
    /// of each per bind-sized chunk.
    fn held_short_hashes(&self, hashes: &[[u8; 20]]) -> Result<HashSet<[u8; 20]>, StateError>;
    /// Those of `hashes` a torrent held here has as its v2 hash: one read
    /// per bind-sized chunk.
    fn held_v2_hashes(&self, hashes: &[[u8; 32]]) -> Result<HashSet<[u8; 32]>, StateError>;
}

/// Those of `count` v1 or v2 hashes that are held.
pub fn held_hashes_sql(column: HashColumn, count: usize) -> String {
    let column = column.as_str();
    format!(
        "SELECT {column} AS held FROM torrents WHERE {column} IN ({})",
        vec!["{}"; count].join(", ")
    )
}

/// The v2 hashes held within each of `count` ranges, both ends in it.
pub fn held_within_sql(count: usize) -> String {
    vec![
        "SELECT infohash_v2 AS held FROM torrents WHERE infohash_v2 >= {} AND infohash_v2 <= {}";
        count
    ]
    .join(" UNION ALL ")
}

// The most ranges one statement asks of: a compound of more is refused.
const MAX_RANGES: usize = 200;

/// A hash a torrent is known by.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HashColumn {
    V1,
    V2,
}

impl HashColumn {
    const fn as_str(self) -> &'static str {
        match self {
            Self::V1 => TorrentColumn::InfohashV1.as_str(),
            Self::V2 => TorrentColumn::InfohashV2.as_str(),
        }
    }
}

// The hash of `N` bytes a row holds.
fn held_hash<const N: usize>(row: &SqlRow, column: TorrentColumn) -> Result<[u8; N], StateError> {
    let held = row.bytes("held")?;
    <[u8; N]>::try_from(&held[..]).map_err(|_| corrupt(column, held.len()))
}

fn held<const N: usize, T: TorrentDatabase + ?Sized>(
    db: &T,
    column: HashColumn,
    hashes: &[[u8; N]],
) -> Result<HashSet<[u8; N]>, StateError> {
    let mut held = HashSet::new();
    if hashes.is_empty() {
        return Ok(held);
    }
    let named = match column {
        HashColumn::V1 => TorrentColumn::InfohashV1,
        HashColumn::V2 => TorrentColumn::InfohashV2,
    };
    let hashes = hashes.to_vec();
    let datastore = db.borrow().datastore();
    db.borrow().run_sql_blocking_read(async move {
        for hashes in hashes.chunks(max_rows_for_engine(datastore.engine(), 1)) {
            let args: Vec<_> = hashes
                .iter()
                .map(|hash| SqlArg::Bytes(hash.to_vec()))
                .collect();
            let sql = held_hashes_sql(column, hashes.len());
            for row in SqlRuntime::fetch_all(datastore.read_exec(), &sql, &args).await? {
                held.insert(held_hash(&row, named)?);
            }
        }
        Ok(held)
    })
}

// A time kept of a search source.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StateTime {
    SnoozedUntil,
    SweptAt,
}

impl StateTime {
    const fn column(self) -> &'static str {
        match self {
            Self::SnoozedUntil => "snoozed_until",
            Self::SweptAt => "swept_at",
        }
    }
}

// Sets `time` of the state of `source`, making its row; nothing is written
// of one edited or gone.
fn set_state<T: TorrentDatabase + ?Sized>(
    db: &T,
    source: AskedSource,
    time: StateTime,
    value: i64,
) -> Result<(), StateError> {
    let datastore = db.borrow().datastore();
    let column = time.column();
    let [id, generation] = source.args();
    db.borrow().run_sql_blocking(async move {
        SqlRuntime::execute(
            datastore.write_exec(),
            &format!(
                "INSERT INTO cross_seed_search_source_state (search_source_id, {column}) \
                 SELECT id, CAST({{}} AS BIGINT) FROM cross_seed_search_sources \
                  WHERE id = {{}} AND generation = {{}} \
                 ON CONFLICT (search_source_id) DO UPDATE SET {column} = excluded.{column}"
            ),
            &[SqlArg::I64(value), id, generation],
        )
        .await
        .map(drop)
    })
}

fn read_sources<T: TorrentDatabase + ?Sized>(
    db: &T,
    only: Option<u32>,
) -> Result<Vec<SearchSource>, StateError> {
    let key = db.borrow().encryption_key().cloned();
    let datastore = db.borrow().datastore();
    db.borrow().run_sql_blocking_read(async move {
        let (one, args) = match only {
            Some(id) => (" WHERE id = {}", vec![SqlArg::I64(i64::from(id))]),
            None => ("", Vec::new()),
        };
        SqlRuntime::fetch_all(
            datastore.read_exec(),
            &format!("{SOURCES_SQL}{one} ORDER BY id"),
            &args,
        )
        .await?
        .iter()
        .map(|row| source_from_row(row, key.as_ref()))
        .collect()
    })
}

impl<T: TorrentDatabase> CrossSeedSearchSources for T {
    fn cross_seed_search_sources(&self) -> Result<Vec<SearchSource>, StateError> {
        read_sources(self, None)
    }

    fn cross_seed_search_source(&self, id: u32) -> Result<Option<SearchSource>, StateError> {
        Ok(read_sources(self, Some(id))?.pop())
    }

    fn cross_seed_search_parts(
        &self,
        ids: &[u32],
    ) -> Result<BTreeMap<u32, SearchParts>, StateError> {
        let mut parts: BTreeMap<u32, SearchParts> = BTreeMap::new();
        if ids.is_empty() {
            return Ok(parts);
        }
        let ids: Vec<_> = ids.iter().map(|id| SqlArg::I64(i64::from(*id))).collect();
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            // Each chunk is bound twice.
            for ids in ids.chunks(max_rows_for_engine(datastore.engine(), 2)) {
                let listed = vec!["{}"; ids.len()].join(", ");
                // One statement: the body and the headers are of one edit.
                let sql = format!(
                    "SELECT id AS search_source_id, generation, {BODY_POSITION} AS position, \
                            '' AS name, body AS value \
                       FROM cross_seed_search_sources WHERE id IN ({listed}) \
                      UNION ALL \
                     SELECT search_source_id, 0, position, name, value \
                       FROM cross_seed_search_source_headers \
                      WHERE search_source_id IN ({listed}) \
                      ORDER BY 1, 3"
                );
                let args = [ids, ids].concat();
                for row in SqlRuntime::fetch_all(datastore.read_exec(), &sql, &args).await? {
                    let id = id_of(&row, TorrentColumn::SearchSourceId)?;
                    let of = parts.entry(id).or_default();
                    if row.i64("position")? == BODY_POSITION {
                        of.generation = row.i64("generation")?;
                        of.body = row.opt_text("value")?;
                    } else {
                        of.headers.push(SearchHeader {
                            name: row.text("name")?,
                            value: row.text("value")?,
                        });
                    }
                }
            }
            Ok(parts)
        })
    }

    fn cross_seed_search_source_linked(&self, id: u32) -> Result<Option<LinkedSource>, StateError> {
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            let args = [SqlArg::I64(i64::from(id))];
            let rows = SqlRuntime::fetch_all(datastore.read_exec(), ASKED_WITH_SQL, &args).await?;
            let Some(first) = rows.first() else {
                return Ok(None);
            };
            let url = first.text("url")?;
            let mut secrets = BTreeSet::new();
            for row in &rows {
                secrets.extend(row.opt_text("secret_id")?.map(SecretId::new));
            }
            Ok(Some(LinkedSource { url, secrets }))
        })
    }

    fn add_cross_seed_search_source(
        &self,
        new: SearchSourceEdit,
    ) -> Result<AddedSource, StateError> {
        let sealed = match &new.secret {
            SecretEdit::Keep | SecretEdit::Clear if new.needs_secret => {
                return Ok(AddedSource::NoSecret);
            }
            SecretEdit::Keep | SecretEdit::Clear => None,
            SecretEdit::Set(secret) => {
                Some(seal_search_secret(self.borrow().encryption_key(), secret)?)
            }
        };
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, WriteLabel::AddCrossSeedSearchSource, |tx| {
                let (new, sealed) = (new.clone(), sealed.clone());
                Box::pin(async move {
                    let kept = tx
                        .fetch_optional(
                            "SELECT COUNT(*) AS kept, MAX(id) AS last \
                               FROM cross_seed_search_sources",
                            &[],
                        )
                        .await?;
                    let (kept, last) = match kept {
                        Some(row) => (row.i64("kept")?, row.opt_i64("last")?.unwrap_or(0)),
                        None => (0, 0),
                    };
                    if kept >= MAX_SEARCH_SOURCES as i64 {
                        return Ok(AddedSource::Full);
                    }
                    let linked: BTreeSet<_> = new.linked.into_iter().collect();
                    if !are_there_tx(tx, linked.iter()).await? {
                        return Ok(AddedSource::LinkedGone);
                    }
                    let given = tx
                        .fetch_optional(
                            "SELECT value FROM settings WHERE key = {}",
                            &[SqlArg::Text(LAST_ID_KEY.to_owned())],
                        )
                        .await?
                        .map(|row| {
                            let value = row.text("value")?;
                            value.parse().map_err(|_| {
                                corrupt(TorrentColumn::LastSearchSourceIdSetting, value)
                            })
                        })
                        .transpose()?
                        .unwrap_or(0);
                    let id = last.max(given).saturating_add(1);
                    let id = u32::try_from(id)
                        .map_err(|_| corrupt(TorrentColumn::NewSearchSourceId, id))?;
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
                        "INSERT INTO cross_seed_search_sources \
                            (id, name, method, url, body, secret, enabled) \
                         VALUES ({}, {}, {}, {}, {}, {}, {})",
                        &[
                            SqlArg::I64(i64::from(id)),
                            SqlArg::Text(new.name),
                            SqlArg::Text(new.method.code().to_owned()),
                            SqlArg::Text(new.url),
                            SqlArg::OptText(new.body),
                            SqlArg::OptText(sealed),
                            SqlArg::I64(i64::from(new.enabled)),
                        ],
                    )
                    .await?;
                    write_headers_tx(tx, id, new.headers).await?;
                    write_linked_tx(tx, id, &linked).await?;
                    Ok(AddedSource::Added(id))
                })
            })
            .await
        })
    }

    fn edit_cross_seed_search_source(
        &self,
        id: u32,
        edit: SearchSourceEdit,
    ) -> Result<EditedSource, StateError> {
        let sealed = match &edit.secret {
            SecretEdit::Keep => None,
            SecretEdit::Clear => Some(None),
            SecretEdit::Set(secret) => Some(Some(seal_search_secret(
                self.borrow().encryption_key(),
                secret,
            )?)),
        };
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking(async move {
            let label = WriteLabel::EditCrossSeedSearchSource;
            SqlRuntime::run_in_transaction(&datastore, label, |tx| {
                let (edit, sealed) = (edit.clone(), sealed.clone());
                Box::pin(async move {
                    let id_arg = || SqlArg::I64(i64::from(id));
                    let Some(was) = tx
                        .fetch_optional(
                            "SELECT method, url, body, secret FROM cross_seed_search_sources \
                              WHERE id = {}",
                            &[id_arg()],
                        )
                        .await?
                    else {
                        return Ok(EditedSource::Gone);
                    };
                    let rekeyed = sealed.is_some();
                    let secret = match sealed {
                        Some(sealed) => sealed,
                        None => was.opt_text("secret")?,
                    };
                    if edit.needs_secret && secret.is_none() {
                        return Ok(EditedSource::NoSecret);
                    }
                    let linked: BTreeSet<_> = edit.linked.into_iter().collect();
                    let linked_before = linked_tx(tx, id).await?;
                    if !are_there_tx(tx, linked.difference(&linked_before)).await? {
                        return Ok(EditedSource::LinkedGone);
                    }
                    let reheaded = headers_tx(tx, id).await? != edit.headers;
                    let otherwise = rekeyed
                        || reheaded
                        || was.text("method")? != edit.method.code()
                        || was.text("url")? != edit.url
                        || was.opt_text("body")? != edit.body;
                    tx.execute(
                        "UPDATE cross_seed_search_sources \
                            SET name = {}, enabled = {}, method = {}, url = {}, body = {}, \
                                secret = {}, generation = generation + {} \
                          WHERE id = {}",
                        &[
                            SqlArg::Text(edit.name),
                            SqlArg::I64(i64::from(edit.enabled)),
                            SqlArg::Text(edit.method.code().to_owned()),
                            SqlArg::Text(edit.url),
                            SqlArg::OptText(edit.body),
                            SqlArg::OptText(secret),
                            SqlArg::I64(i64::from(otherwise)),
                            id_arg(),
                        ],
                    )
                    .await?;
                    if reheaded {
                        tx.execute(
                            "DELETE FROM cross_seed_search_source_headers \
                              WHERE search_source_id = {}",
                            &[id_arg()],
                        )
                        .await?;
                        write_headers_tx(tx, id, edit.headers).await?;
                    }
                    if linked != linked_before {
                        tx.execute(
                            "DELETE FROM search_source_secrets WHERE search_source_id = {}",
                            &[id_arg()],
                        )
                        .await?;
                        write_linked_tx(tx, id, &linked).await?;
                    }
                    if otherwise {
                        tx.execute(
                            "UPDATE cross_seed_search_source_state \
                                SET snoozed_until = NULL, fault = NULL, fault_status = NULL, \
                                    fault_at = NULL \
                              WHERE search_source_id = {}",
                            &[id_arg()],
                        )
                        .await?;
                    }
                    Ok(EditedSource::Edited)
                })
            })
            .await
        })
    }

    fn delete_cross_seed_search_source(&self, id: u32) -> Result<bool, StateError> {
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking(async move {
            forget_origin(&datastore, CrossSeedOrigin::Search, id).await?;
            SqlRuntime::run_in_transaction(
                &datastore,
                WriteLabel::DeleteCrossSeedSearchSource,
                |tx| {
                    Box::pin(async move {
                        let gone = tx
                            .execute(
                                "DELETE FROM cross_seed_search_sources WHERE id = {}",
                                &[SqlArg::I64(i64::from(id))],
                            )
                            .await?;
                        forget_origin_tx(tx, CrossSeedOrigin::Search, id).await?;
                        Ok(gone > 0)
                    })
                },
            )
            .await
        })
    }

    fn cross_seed_search_source_states(
        &self,
    ) -> Result<BTreeMap<u32, SearchSourceState>, StateError> {
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            SqlRuntime::fetch_all(datastore.read_exec(), STATE_SQL, &[])
                .await?
                .iter()
                .map(|row| {
                    Ok((
                        id_of(row, TorrentColumn::SearchSourceId)?,
                        state_from_row(row)?,
                    ))
                })
                .collect()
        })
    }

    fn cross_seed_search_source_state(&self, id: u32) -> Result<SearchSourceState, StateError> {
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            Ok(SqlRuntime::fetch_optional(
                datastore.read_exec(),
                &format!("{STATE_SQL} WHERE search_source_id = {{}}"),
                &[SqlArg::I64(i64::from(id))],
            )
            .await?
            .as_ref()
            .map(state_from_row)
            .transpose()?
            .unwrap_or_default())
        })
    }

    fn snooze_cross_seed_search_source(
        &self,
        source: AskedSource,
        until: i64,
    ) -> Result<(), StateError> {
        set_state(self, source, StateTime::SnoozedUntil, until)
    }

    fn note_cross_seed_search_fault(
        &self,
        source: AskedSource,
        fault: SearchFault,
        at: i64,
    ) -> Result<(), StateError> {
        let [id, generation] = source.args();
        let args = [
            SqlArg::Text(fault.code().to_owned()),
            SqlArg::OptI64(fault.status().map(i64::from)),
            SqlArg::I64(at),
            id,
            generation,
        ];
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking(async move {
            SqlRuntime::execute(
                datastore.write_exec(),
                "INSERT INTO cross_seed_search_source_state \
                    (search_source_id, fault, fault_status, fault_at) \
                 SELECT id, CAST({} AS TEXT), CAST({} AS BIGINT), CAST({} AS BIGINT) \
                   FROM cross_seed_search_sources WHERE id = {} AND generation = {} \
                 ON CONFLICT (search_source_id) DO UPDATE \
                    SET fault = excluded.fault, fault_status = excluded.fault_status, \
                        fault_at = excluded.fault_at",
                &args,
            )
            .await
            .map(drop)
        })
    }

    fn begin_cross_seed_sweep(&self, source: AskedSource, at: i64) -> Result<(), StateError> {
        set_state(self, source, StateTime::SweptAt, at)?;
        let at = SqlArg::I64(at);
        let args = [
            at.clone(),
            at.clone(),
            at.clone(),
            SqlArg::I64(i64::from(source.id)),
            at,
        ];
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking(async move {
            SqlRuntime::execute(
                datastore.write_exec(),
                "UPDATE cross_seed_searches \
                    SET last_at = {}, first_at = CASE WHEN first_at > {} THEN {} ELSE first_at END \
                  WHERE search_source_id = {} AND last_at > {}",
                &args,
            )
            .await
            .map(drop)
        })
    }

    fn cross_seed_searchee(
        &self,
        source: u32,
        kind: CrossSeedSourceKind,
        job_id: JobId,
        again: SearchAgain,
    ) -> Result<Option<Searchee>, StateError> {
        let args = [
            SqlArg::I64(i64::from(source)),
            SqlArg::I64(stored(job_id.0)?),
            SqlArg::I64(again.last_by),
            SqlArg::I64(again.first_from),
        ];
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            SqlRuntime::fetch_optional(datastore.read_exec(), &searchee_sql(kind), &args)
                .await?
                .as_ref()
                .map(searchee_from_row)
                .transpose()
        })
    }

    fn cross_seed_search_due_on(
        &self,
        job_id: JobId,
        again: SearchAgain,
    ) -> Result<Option<DueOn>, StateError> {
        let job_id = stored(job_id.0)?;
        let args = [job_id, job_id, job_id, again.last_by, again.first_from].map(SqlArg::I64);
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            let rows = SqlRuntime::fetch_all(datastore.read_exec(), &due_on_sql(), &args).await?;
            let Some(first) = rows.first() else {
                return Ok(None);
            };
            let kind = subject_of(first)?;
            let mut sources = BTreeSet::new();
            for row in &rows {
                if subject_of(row)? == kind && row.opt_i64("search_source_id")?.is_some() {
                    sources.insert(id_of(row, TorrentColumn::SearchSourceId)?);
                }
            }
            Ok(Some(DueOn { kind, sources }))
        })
    }

    fn cross_seed_never_searched(
        &self,
        source: u32,
        usenet: bool,
        after: Option<JobId>,
        limit: usize,
    ) -> Result<Vec<Searchee>, StateError> {
        // Before every job: no id is negative.
        let past = SqlArg::I64(after.map_or(Ok(-1), |after| stored(after.0))?);
        let source = SqlArg::I64(i64::from(source));
        let mut args = vec![past.clone(), source.clone()];
        if usenet {
            args.extend([past, source]);
        }
        args.push(SqlArg::I64(i64::try_from(limit).unwrap_or(i64::MAX)));
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            SqlRuntime::fetch_all(datastore.read_exec(), &never_searched_sql(usenet), &args)
                .await?
                .iter()
                .map(searchee_from_row)
                .collect()
        })
    }

    fn cross_seed_search_again(
        &self,
        source: u32,
        usenet: bool,
        again: SearchAgain,
        after: Option<SearchedPlace>,
        limit: usize,
    ) -> Result<Vec<(SearchedPlace, Searchee)>, StateError> {
        let (last_at, job_id) = match after {
            Some(after) => (after.last_at, stored(after.job_id.0)?),
            None => (i64::MIN, -1),
        };
        let args = [
            SqlArg::I64(i64::from(source)),
            SqlArg::I64(again.first_from),
            SqlArg::I64(again.last_by),
            SqlArg::I64(again.first_from),
            SqlArg::I64(last_at),
            SqlArg::I64(job_id),
            SqlArg::I64(i64::try_from(limit).unwrap_or(i64::MAX)),
        ];
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            SqlRuntime::fetch_all(datastore.read_exec(), &search_again_sql(usenet), &args)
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
        source: AskedSource,
        kind: CrossSeedSourceKind,
        job_id: JobId,
        at: i64,
    ) -> Result<(), StateError> {
        let table = match kind {
            CrossSeedSourceKind::Torrent => "torrents",
            CrossSeedSourceKind::Usenet => "cross_seed_usenet_jobs",
        };
        let subject = kind.code();
        let [id, generation] = source.args();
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
                &format!(
                    "INSERT INTO cross_seed_searches \
                            (job_id, subject, search_source_id, first_at, last_at) \
                     SELECT t.job_id, '{subject}', s.id, CAST({{}} AS BIGINT), CAST({{}} AS BIGINT) \
                       FROM {table} t, cross_seed_search_sources s \
                      WHERE t.job_id = {{}} AND s.id = {{}} AND s.generation = {{}} \
                     ON CONFLICT (job_id, subject, search_source_id) \
                        DO UPDATE SET last_at = excluded.last_at"
                ),
                &args,
            )
            .await
            .map(drop)
        })
    }

    fn last_cross_seed_searches(&self) -> Result<BTreeMap<u32, i64>, StateError> {
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            let mut last = BTreeMap::new();
            for row in SqlRuntime::fetch_all(datastore.read_exec(), LAST_SEARCHES_SQL, &[]).await? {
                if let Some(at) = row.opt_i64("last_at")? {
                    last.insert(id_of(&row, TorrentColumn::SearchSourceId)?, at);
                }
            }
            Ok(last)
        })
    }

    fn held_short_hashes(&self, hashes: &[[u8; 20]]) -> Result<HashSet<[u8; 20]>, StateError> {
        let mut held = held(self, HashColumn::V1, hashes)?;
        let others: Vec<_> = hashes
            .iter()
            .filter(|hash| !held.contains(*hash))
            .copied()
            .collect();
        if others.is_empty() {
            return Ok(held);
        }
        let datastore = self.borrow().datastore();
        let v2 = self.borrow().run_sql_blocking_read(async move {
            let mut held = Vec::new();
            for hashes in others.chunks(MAX_RANGES) {
                let args: Vec<_> = hashes
                    .iter()
                    .flat_map(|hash| {
                        [0, u8::MAX].map(|rest| {
                            let mut end = hash.to_vec();
                            end.resize(32, rest);
                            SqlArg::Bytes(end)
                        })
                    })
                    .collect();
                let sql = held_within_sql(hashes.len());
                for row in SqlRuntime::fetch_all(datastore.read_exec(), &sql, &args).await? {
                    held.push(held_hash::<32>(&row, TorrentColumn::InfohashV2)?);
                }
            }
            Ok(held)
        })?;
        held.extend(
            v2.iter()
                .filter_map(|hash| hash.first_chunk::<20>().copied()),
        );
        Ok(held)
    }

    fn held_v2_hashes(&self, hashes: &[[u8; 32]]) -> Result<HashSet<[u8; 32]>, StateError> {
        held(self, HashColumn::V2, hashes)
    }
}
