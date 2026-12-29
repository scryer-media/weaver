// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! What the operator chose for browsing I2P sites, the login their browsers
//! give, and the address book of site names. None of it needs the instance's
//! key: the password is kept as its hash alone.

use super::*;
use crate::persistence::{WriteLabel, sql_runtime};
use std::num::{NonZeroU16, NonZeroU32};
use weaver_server_base::runtime::environment::DeploymentEnvironment;

/// Where the browser proxy listens until the operator says.
pub const BROWSING_PORT: NonZeroU16 = match NonZeroU16::new(4444) {
    Some(port) => port,
    None => NonZeroU16::MAX,
};
/// The most names an address book has.
pub const MAX_BOOK_NAMES: usize = 100_000;
/// The length of the text a `.b32.i2p` name has before its suffix.
pub const BOOK_B32_LEN: usize = 52;
const B32_ENDING: &str = ".b32.i2p";
/// The most names of the book one page has.
pub const MAX_BOOK_PAGE: usize = 200;
/// The most sites the operator can mark as favourites.
pub const MAX_SITE_FAVORITES: usize = 256;
/// The most sites whose scripts the operator chose for that are held.
pub const MAX_SITE_SCRIPTS: usize = 4096;

/// The interfaces the browser proxy listens on.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum BrowsingBind {
    /// This host alone.
    #[default]
    Loopback,
    AllInterfaces,
}

impl BrowsingBind {
    /// What an install offers, the first being its own choice. No browser
    /// reaches the loopback of a container.
    pub const fn offered(deployment: DeploymentEnvironment) -> &'static [Self] {
        match deployment {
            DeploymentEnvironment::Native => &[Self::Loopback, Self::AllInterfaces],
            DeploymentEnvironment::Docker | DeploymentEnvironment::Container => {
                &[Self::AllInterfaces]
            }
        }
    }

    /// What is listened on where this is stored: itself if the install offers
    /// it, else the first it offers.
    pub fn in_effect(self, deployment: DeploymentEnvironment) -> Self {
        let offered = Self::offered(deployment);
        if offered.contains(&self) {
            return self;
        }
        offered.first().copied().unwrap_or(self)
    }

    const fn code(self) -> i32 {
        match self {
            Self::Loopback => 0,
            Self::AllInterfaces => 1,
        }
    }

    const fn from_code(code: i32) -> Option<Self> {
        match code {
            0 => Some(Self::Loopback),
            1 => Some(Self::AllInterfaces),
            _ => None,
        }
    }
}

/// What a browser on another host signs in to the proxy with.
#[derive(Clone, PartialEq, Eq)]
pub struct BrowsingLogin {
    pub username: String,
    pub password_hash: [u8; 32],
}

#[derive(Clone, PartialEq, Eq)]
pub struct BrowsingSettings {
    pub enabled: bool,
    pub port: NonZeroU16,
    pub bind: BrowsingBind,
    /// Made when browsing is first enabled, and kept from there.
    pub login: Option<BrowsingLogin>,
}

impl Default for BrowsingSettings {
    fn default() -> Self {
        Self {
            enabled: false,
            port: BROWSING_PORT,
            bind: BrowsingBind::default(),
            login: None,
        }
    }
}

/// A site's name in its canonical form, and what its `.b32.i2p` name spells.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BookEntry {
    pub name: String,
    pub b32: String,
}

/// Where a listed site is from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SiteSource {
    /// The address book.
    Book,
    /// The operator: a favourite the book does not have.
    Own,
}

/// A site as it is listed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BookSite {
    pub name: String,
    /// What its `.b32.i2p` name spells. None for a site of the operator's own
    /// that is named otherwise: its name is not looked up.
    pub b32: Option<String>,
    /// Whether the operator marked it.
    pub favorite: bool,
    pub source: SiteSource,
}

impl BookSite {
    // `b32` is the book's, which has one for each name.
    fn listed(name: String, b32: Option<String>, favorite: bool) -> Self {
        let (b32, source) = match b32 {
            Some(b32) => (Some(b32), SiteSource::Book),
            None => (
                name.strip_suffix(B32_ENDING).map(str::to_owned),
                SiteSource::Own,
            ),
        };
        Self {
            name,
            b32,
            favorite,
            source,
        }
    }
}

/// Which sites a page of the book is of.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BookSites {
    All,
    Favorites,
}

/// How marking a site as a favourite, or no longer, ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SetFavorite {
    /// It is as asked, whether or not it was before.
    Saved,
    /// `MAX_SITE_FAVORITES` are held.
    Full,
}

/// Whether a site shown in a frame of the web runs its scripts there.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SiteScripts {
    On,
    Off,
}

/// What the operator chose for a site's scripts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SiteScriptsChoice {
    /// Nothing yet, or so long ago that it is held no longer.
    NotChosen,
    On,
    Off,
}

/// Which address book is held.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BookRelease {
    pub release: NonZeroU32,
    pub fetched_at: UnixSeconds,
}

/// The browsing rows of the database.
#[derive(Clone)]
pub struct BrowsingStore {
    sql: Lane,
}

impl BrowsingStore {
    /// For code that is on the database runtime already.
    pub fn new(db: StoreDatastore) -> Self {
        Self {
            sql: Lane::here(db),
        }
    }

    /// For every other: the statements run on the database runtime.
    pub fn dispatched(db: &Database) -> Self {
        Self {
            sql: Lane::dispatched(db),
        }
    }

    pub async fn settings(&self) -> I2pResult<BrowsingSettings> {
        let row = self
            .sql
            .fetch_optional(
                "SELECT enabled, port, bind, username, password_hash
               FROM i2p_browsing_settings WHERE id = 1",
                vec![],
            )
            .await
            .map_err(storage)?;
        let Some(row) = row else {
            return Ok(BrowsingSettings::default());
        };
        let login = match (
            row.opt_text("username").map_err(storage)?,
            row.opt_bytes("password_hash").map_err(storage)?,
        ) {
            (Some(username), Some(hash)) => Some(BrowsingLogin {
                username,
                password_hash: hash.try_into().map_err(|_| refused())?,
            }),
            (None, None) => None,
            (Some(_), None) | (None, Some(_)) => return Err(refused()),
        };
        Ok(BrowsingSettings {
            enabled: flag(&row, "enabled")?,
            port: u16::try_from(row.i32("port").map_err(storage)?)
                .ok()
                .and_then(NonZeroU16::new)
                .ok_or_else(refused)?,
            bind: BrowsingBind::from_code(row.i32("bind").map_err(storage)?).ok_or_else(refused)?,
            login,
        })
    }

    /// Save `settings`. The address book goes with browsing disabled.
    pub async fn save_settings(&self, settings: &BrowsingSettings) -> I2pResult<()> {
        let (username, password_hash) = match &settings.login {
            Some(login) => (
                Some(login.username.clone()),
                Some(login.password_hash.to_vec()),
            ),
            None => (None, None),
        };
        let args = Arc::new([
            Arg::I32(i32::from(settings.enabled)),
            Arg::I32(i32::from(settings.port.get())),
            Arg::I32(settings.bind.code()),
            Arg::OptText(username),
            Arg::OptBytes(password_hash),
        ]);
        let enabled = settings.enabled;
        self.sql
            .transaction(WriteLabel::I2pBrowsingSaveSettings, move |tx| {
                let args = Arc::clone(&args);
                Box::pin(async move {
                    tx.execute(
                        "INSERT INTO i2p_browsing_settings
                         (id, enabled, port, bind, username, password_hash)
                     VALUES (1, {}, {}, {}, {}, {})
                     ON CONFLICT (id) DO UPDATE SET enabled = excluded.enabled,
                         port = excluded.port, bind = excluded.bind,
                         username = excluded.username,
                         password_hash = excluded.password_hash",
                        args.as_ref(),
                    )
                    .await?;
                    if !enabled {
                        tx.execute("DELETE FROM i2p_address_book", &[]).await?;
                        tx.execute("DELETE FROM i2p_address_book_release", &[])
                            .await?;
                    }
                    Ok(())
                })
            })
            .await
            .map_err(fault_of)
    }

    /// What the `.b32.i2p` name of `name`, a canonical one, spells. A name
    /// the operator took out of the router's own list stays out.
    pub async fn book_b32(&self, name: &str) -> I2pResult<Option<String>> {
        self.sql
            .fetch_optional(
                "SELECT b32 FROM i2p_address_book WHERE name = {}
                AND NOT EXISTS (SELECT 1 FROM i2p_name WHERE name = {})",
                vec![Arg::Text(name.to_owned()), Arg::Text(name.to_owned())],
            )
            .await
            .map_err(storage)?
            .map(|row| row.text("b32").map_err(storage))
            .transpose()
    }

    /// The book held, if one is.
    pub async fn book_release(&self) -> I2pResult<Option<BookRelease>> {
        let row = self
            .sql
            .fetch_optional(
                "SELECT release, fetched_at FROM i2p_address_book_release WHERE id = 1",
                vec![],
            )
            .await
            .map_err(storage)?;
        row.map(|row| {
            Ok(BookRelease {
                release: u32::try_from(row.i64("release").map_err(storage)?)
                    .ok()
                    .and_then(NonZeroU32::new)
                    .ok_or_else(refused)?,
                fetched_at: UnixSeconds(
                    u64::try_from(row.i64("fetched_at").map_err(storage)?)
                        .map_err(|_| refused())?,
                ),
            })
        })
        .transpose()
    }

    /// Hold `entries` and nothing else, as the book `held` names. False, with
    /// nothing written, when browsing was disabled meanwhile.
    pub async fn replace_book(
        &self,
        held: BookRelease,
        entries: Vec<BookEntry>,
    ) -> I2pResult<bool> {
        if entries.len() > MAX_BOOK_NAMES {
            return Err(I2pFault::NamesFull);
        }
        let release = Arc::new([
            Arg::I64(held.release.get().into()),
            Arg::I64(i64::try_from(held.fetched_at.0).map_err(|_| refused())?),
        ]);
        let entries = Arc::new(entries);
        self.sql
            .transaction(WriteLabel::I2pBrowsingReplaceBook, move |tx| {
                let (release, entries) = (Arc::clone(&release), Arc::clone(&entries));
                Box::pin(async move {
                    let wanted = tx
                        .fetch_optional(
                            "SELECT id FROM i2p_browsing_settings WHERE id = 1 AND enabled = 1",
                            &[],
                        )
                        .await?;
                    if wanted.is_none() {
                        return Ok(false);
                    }
                    tx.execute("DELETE FROM i2p_address_book", &[]).await?;
                    for batch in entries.chunks(sql_runtime::max_rows_for_tx(tx, 2)) {
                        let values = vec!["({}, {})"; batch.len()].join(",");
                        let args: Vec<Arg> = batch
                            .iter()
                            .flat_map(|entry| {
                                [Arg::Text(entry.name.clone()), Arg::Text(entry.b32.clone())]
                            })
                            .collect();
                        tx.execute(
                            &format!("INSERT INTO i2p_address_book (name, b32) VALUES {values}"),
                            &args,
                        )
                        .await?;
                    }
                    tx.execute(
                        "INSERT INTO i2p_address_book_release (id, release, fetched_at)
                     VALUES (1, {}, {})
                     ON CONFLICT (id) DO UPDATE SET release = excluded.release,
                         fetched_at = excluded.fetched_at",
                        release.as_ref(),
                    )
                    .await?;
                    Ok(true)
                })
            })
            .await
            .map_err(fault_of)
    }

    /// Mark the site at `host`, as its address has it, as a favourite, or no
    /// longer. It need not be in the address book.
    pub async fn set_favorite(
        &self,
        host: &str,
        favorite: bool,
        now: UnixSeconds,
    ) -> I2pResult<SetFavorite> {
        if !favorite {
            self.sql
                .execute(
                    "DELETE FROM i2p_site_favorites WHERE name = {}",
                    vec![Arg::Text(host.to_owned())],
                )
                .await
                .map_err(storage)?;
            return Ok(SetFavorite::Saved);
        }
        // Nothing to write: it is so already, or cannot be.
        if self.add_favorite(host, now).await? > 0 || self.is_favorite(host).await? {
            Ok(SetFavorite::Saved)
        } else {
            Ok(SetFavorite::Full)
        }
    }

    /// Whether the site at `host`, as its address has it, is a favourite.
    pub async fn is_favorite(&self, host: &str) -> I2pResult<bool> {
        let row = self
            .sql
            .fetch_optional(
                "SELECT CASE WHEN EXISTS (SELECT 1 FROM i2p_site_favorites WHERE name = {})
                         THEN 1 ELSE 0 END AS favorite",
                vec![Arg::Text(host.to_owned())],
            )
            .await
            .map_err(storage)?
            .ok_or_else(refused)?;
        flag(&row, "favorite")
    }

    // The rows written: none where the site is a favourite already, or as many
    // are held as may be.
    async fn add_favorite(&self, host: &str, now: UnixSeconds) -> I2pResult<u64> {
        let args = Arc::new([
            Arg::Text(host.to_owned()),
            Arg::I64(i64::try_from(now.0).map_err(|_| refused())?),
            Arg::I64(i64::try_from(MAX_SITE_FAVORITES).map_err(|_| refused())?),
        ]);
        self.sql
            .transaction(WriteLabel::I2pBrowsingSetFavorite, move |tx| {
                let args = Arc::clone(&args);
                Box::pin(async move {
                    // Two at once would each count without the other. SQLite has
                    // one writer.
                    if matches!(tx, SqlTx::Postgres(_)) {
                        tx.execute(
                            "LOCK TABLE i2p_site_favorites IN SHARE ROW EXCLUSIVE MODE",
                            &[],
                        )
                        .await?;
                    }
                    tx.execute(
                        "INSERT INTO i2p_site_favorites (name, added_at)
                     SELECT {}, {}
                      WHERE (SELECT COUNT(*) FROM i2p_site_favorites) < {}
                     ON CONFLICT (name) DO NOTHING",
                        args.as_ref(),
                    )
                    .await
                })
            })
            .await
            .map_err(fault_of)
    }

    /// What the operator chose for the scripts of the site at `host`, as its
    /// address has it.
    pub async fn site_scripts(&self, host: &str) -> I2pResult<SiteScriptsChoice> {
        let row = self
            .sql
            .fetch_optional(
                "SELECT scripts FROM i2p_site_scripts WHERE name = {}",
                vec![Arg::Text(host.to_owned())],
            )
            .await
            .map_err(storage)?;
        let Some(row) = row else {
            return Ok(SiteScriptsChoice::NotChosen);
        };
        Ok(if flag(&row, "scripts")? {
            SiteScriptsChoice::On
        } else {
            SiteScriptsChoice::Off
        })
    }

    /// Hold what the operator chose for the scripts of the site at `host`,
    /// which need not be in the address book. One site more than
    /// `MAX_SITE_SCRIPTS` takes the place of the one set longest ago.
    pub async fn set_site_scripts(
        &self,
        host: &str,
        scripts: SiteScripts,
        now: UnixSeconds,
    ) -> I2pResult<()> {
        let scripts = match scripts {
            SiteScripts::On => 1,
            SiteScripts::Off => 0,
        };
        let most = i64::try_from(MAX_SITE_SCRIPTS).map_err(|_| refused())?;
        let row = Arc::new([
            Arg::Text(host.to_owned()),
            Arg::I32(scripts),
            Arg::I64(i64::try_from(now.0).map_err(|_| refused())?),
        ]);
        // The site just set stays, also where the clock was put back.
        let past = Arc::new([
            Arg::Text(host.to_owned()),
            Arg::I64(most),
            Arg::I64(most.saturating_sub(1)),
        ]);
        self.sql
            .transaction(WriteLabel::I2pBrowsingSetScripts, move |tx| {
                let (row, past) = (Arc::clone(&row), Arc::clone(&past));
                Box::pin(async move {
                    // Two at once would each count without the other. SQLite has
                    // one writer.
                    if matches!(tx, SqlTx::Postgres(_)) {
                        tx.execute(
                            "LOCK TABLE i2p_site_scripts IN SHARE ROW EXCLUSIVE MODE",
                            &[],
                        )
                        .await?;
                    }
                    tx.execute(
                        "INSERT INTO i2p_site_scripts (name, scripts, set_at)
                     VALUES ({}, {}, {})
                     ON CONFLICT (name) DO UPDATE
                        SET scripts = excluded.scripts, set_at = excluded.set_at",
                        row.as_ref(),
                    )
                    .await?;
                    tx.execute(
                        "DELETE FROM i2p_site_scripts WHERE name IN (
                         SELECT name FROM i2p_site_scripts
                          WHERE name <> {}
                          ORDER BY set_at DESC, name DESC
                          LIMIT {} OFFSET {})",
                        past.as_ref(),
                    )
                    .await
                })
            })
            .await
            .map_err(fault_of)?;
        Ok(())
    }

    /// The sites past `after`, of those whose name has `filter` in it: the
    /// favourites, in the book or not, and then the rest of the book if
    /// `sites` has it, each in order of name. `limit` of them, or `MAX_BOOK_PAGE` where that is fewer.
    /// None while browsing is off.
    pub async fn book_page(
        &self,
        sites: BookSites,
        filter: Option<&str>,
        after: Option<&str>,
        limit: usize,
    ) -> I2pResult<Page<BookSite>> {
        let limit = bounded_page_size(limit, MAX_BOOK_PAGE).map_err(|_| refused())?;
        // Every name is lower case.
        let filter = filter
            .map(str::to_ascii_lowercase)
            .filter(|filter| !filter.is_empty())
            .map(|filter| Arg::Text(sql_runtime::contains_pattern(&filter)));
        let after = after.map(|after| Arg::Text(after.to_owned()));
        // One past the page tells whether there is another.
        let bound = Arg::I64(i64::try_from(limit + 1).map_err(|_| refused())?);
        let (sql, args) = page_query(sites, filter, after, bound);
        let mut rows = self.sql.fetch_all(sql, args).await.map_err(storage)?;
        let more = rows.len() > limit;
        rows.truncate(limit);
        let rows = rows
            .iter()
            .map(|row| {
                Ok(BookSite::listed(
                    row.text("name").map_err(storage)?,
                    row.opt_text("b32").map_err(storage)?,
                    flag(row, "favorite")?,
                ))
            })
            .collect::<I2pResult<Vec<_>>>()?;
        Ok(Page { rows, more })
    }
}

// A page of the book in one statement. Its two arms each read `bound` rows by
// a key, so the sort that joins them is never of the book. `after` being a
// favourite, the page resumes among them and has the rest from its start;
// being any other name, the favourites are behind it. A page of the favourites
// alone has the first arm, and resumes at any name.
fn page_query(
    sites: BookSites,
    filter: Option<Arg>,
    after: Option<Arg>,
    bound: Arg,
) -> (String, Vec<Arg>) {
    const IS_FAVORITE: &str = "EXISTS (SELECT 1 FROM i2p_site_favorites WHERE name = {})";
    let mut args = Vec::new();
    let matching = |args: &mut Vec<Arg>, name: &str| match &filter {
        Some(filter) => {
            args.push(filter.clone());
            format!(" AND {name} LIKE {{}} ESCAPE '\\'")
        }
        None => String::new(),
    };

    let mut favorites = String::new();
    if let Some(after) = &after {
        favorites.push_str(" AND f.name > {}");
        args.push(after.clone());
        match sites {
            BookSites::All => {
                favorites.push_str(&format!(" AND {IS_FAVORITE}"));
                args.push(after.clone());
            }
            BookSites::Favorites => {}
        }
    }
    favorites.push_str(&matching(&mut args, "f.name"));
    args.push(bound.clone());
    // Browsing off has no book, but keeps the favourites.
    let favorites = format!(
        "SELECT f.name, b.b32, 1 AS favorite
           FROM i2p_site_favorites f LEFT JOIN i2p_address_book b ON b.name = f.name
          WHERE EXISTS (SELECT 1 FROM i2p_browsing_settings
                         WHERE id = 1 AND enabled = 1){favorites}
          ORDER BY f.name LIMIT {{}}"
    );
    match sites {
        BookSites::Favorites => return (favorites, args),
        BookSites::All => {}
    }

    let mut rest = String::new();
    if let Some(after) = after {
        rest = format!(" AND b.name > CASE WHEN {IS_FAVORITE} THEN '' ELSE {{}} END");
        args.extend([after.clone(), after]);
    }
    rest.push_str(&matching(&mut args, "b.name"));
    args.extend([bound.clone(), bound]);

    let sql = format!(
        "SELECT name, b32, favorite FROM (
             SELECT name, b32, favorite FROM ({favorites}) AS favorites
             UNION ALL
             SELECT name, b32, favorite FROM (
                 SELECT b.name, b.b32, 0 AS favorite
                   FROM i2p_address_book b
                  WHERE NOT EXISTS (SELECT 1 FROM i2p_site_favorites f WHERE f.name = b.name){rest}
                  ORDER BY b.name LIMIT {{}}) AS rest
         ) AS page
         ORDER BY favorite DESC, name LIMIT {{}}"
    );
    (sql, args)
}
