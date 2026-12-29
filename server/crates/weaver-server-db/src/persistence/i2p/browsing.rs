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
/// The most names of the book one page has.
pub const MAX_BOOK_PAGE: usize = 200;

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

/// Which address book is held.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BookRelease {
    pub release: NonZeroU32,
    pub fetched_at: UnixSeconds,
}

/// The browsing rows of the database.
#[derive(Clone)]
pub struct BrowsingStore {
    db: StoreDatastore,
}

impl BrowsingStore {
    pub fn new(db: StoreDatastore) -> Self {
        Self { db }
    }

    pub async fn settings(&self) -> I2pResult<BrowsingSettings> {
        let row = Sql::fetch_optional(
            self.db.read_exec(),
            "SELECT enabled, port, bind, username, password_hash
               FROM i2p_browsing_settings WHERE id = 1",
            &[],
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
        Sql::run_in_transaction(&self.db, WriteLabel::I2pBrowsingSaveSettings, move |tx| {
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
        Sql::fetch_optional(
            self.db.read_exec(),
            "SELECT b32 FROM i2p_address_book WHERE name = {}
                AND NOT EXISTS (SELECT 1 FROM i2p_name WHERE name = {})",
            &[Arg::Text(name.to_owned()), Arg::Text(name.to_owned())],
        )
        .await
        .map_err(storage)?
        .map(|row| row.text("b32").map_err(storage))
        .transpose()
    }

    /// The book held, if one is.
    pub async fn book_release(&self) -> I2pResult<Option<BookRelease>> {
        let row = Sql::fetch_optional(
            self.db.read_exec(),
            "SELECT release, fetched_at FROM i2p_address_book_release WHERE id = 1",
            &[],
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
        Sql::run_in_transaction(&self.db, WriteLabel::I2pBrowsingReplaceBook, move |tx| {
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

    /// The entries past `after` in order of name, of those whose name has
    /// `filter` in it: `limit` of them, or `MAX_BOOK_PAGE` where that is
    /// fewer.
    pub async fn book_page(
        &self,
        filter: Option<&str>,
        after: Option<&str>,
        limit: usize,
    ) -> I2pResult<Page<BookEntry>> {
        let limit = bounded_page_size(limit, MAX_BOOK_PAGE).map_err(|_| refused())?;
        let mut sql = String::from("SELECT name, b32 FROM i2p_address_book WHERE name > {}");
        let mut args = vec![Arg::Text(after.unwrap_or_default().to_owned())];
        // Every name is lower case.
        let filter = filter.map(str::to_ascii_lowercase);
        if let Some(filter) = filter.as_deref().filter(|filter| !filter.is_empty()) {
            sql.push_str(" AND name LIKE {} ESCAPE '\\'");
            args.push(Arg::Text(sql_runtime::contains_pattern(filter)));
        }
        // One past the page tells whether there is another.
        sql.push_str(" ORDER BY name LIMIT {}");
        args.push(Arg::I64(i64::try_from(limit + 1).map_err(|_| refused())?));
        let mut rows = Sql::fetch_all(self.db.read_exec(), &sql, &args)
            .await
            .map_err(storage)?;
        let more = rows.len() > limit;
        rows.truncate(limit);
        let rows = rows
            .iter()
            .map(|row| {
                Ok(BookEntry {
                    name: row.text("name").map_err(storage)?,
                    b32: row.text("b32").map_err(storage)?,
                })
            })
            .collect::<I2pResult<Vec<_>>>()?;
        Ok(Page { rows, more })
    }
}
