// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use crate::resolve::cross_seed::{MADE_CURSOR, bad_cursor, cursor_parts, page_limit};
use crate::resolve::torrents::{MagnetShare, refuse_detail_only, service, shown_of};
use crate::torrents::types::TorrentGql;
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use graphql_turbo::{Context, Enum, Object, Result};
use weaver_server_api_core::observability::state_error;
use weaver_server_core::jobs::ids::JobId;
use weaver_server_core::torrents::model::{CrossSeedOrigin, CrossSeedSourceKind, LinkKind};
use weaver_server_core::torrents::service::listing::Shown;

/// What asked for a torrent to be made from another's files.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(name = "CrossSeedOrigin")]
pub enum CrossSeedOriginGql {
    /// The operator, or an app that added it.
    Operator,
    /// An RSS feed, by a rule with the `MATCH` action.
    Feed,
    /// A search source, by a search of it.
    Search,
    /// A program that announced a release to `POST /api/announce`.
    Announce,
}

impl From<CrossSeedOrigin> for CrossSeedOriginGql {
    fn from(origin: CrossSeedOrigin) -> Self {
        match origin {
            CrossSeedOrigin::Operator => Self::Operator,
            CrossSeedOrigin::Feed => Self::Feed,
            CrossSeedOrigin::Search => Self::Search,
            CrossSeedOrigin::Announce => Self::Announce,
        }
    }
}

/// What a cross-seed's files were made from.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(name = "CrossSeedSourceKind")]
pub enum CrossSeedSourceKindGql {
    /// Another torrent's files.
    Torrent,
    /// The files a finished Usenet job delivered.
    Usenet,
}

impl From<CrossSeedSourceKind> for CrossSeedSourceKindGql {
    fn from(kind: CrossSeedSourceKind) -> Self {
        match kind {
            CrossSeedSourceKind::Torrent => Self::Torrent,
            CrossSeedSourceKind::Usenet => Self::Usenet,
        }
    }
}

/// How a cross-seed's files were made from another torrent's.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(name = "CrossSeedLink")]
pub enum CrossSeedLinkGql {
    /// Files of their own that share blocks until one is written.
    Cloned,
    /// The other torrent's very files under other names.
    HardLinked,
    /// The other torrent's files, or hard links of them, once; copied since
    /// by a move.
    Copied,
    /// The other torrent's files, where they are and as they are named.
    InPlace,
}

impl From<LinkKind> for CrossSeedLinkGql {
    fn from(link: LinkKind) -> Self {
        match link {
            LinkKind::Cloned => Self::Cloned,
            LinkKind::HardLinked => Self::HardLinked,
            LinkKind::Copied => Self::Copied,
            LinkKind::InPlace => Self::InPlace,
        }
    }
}

struct Made {
    items: Vec<TorrentGql>,
    next_cursor: Option<String>,
}

/// One page of the cross-seeds made from a torrent's files.
pub struct CrossSeedPageGql {
    source: JobId,
    after: Option<JobId>,
    limit: usize,
    shown: Shown,
    // Shared by the items and the next cursor.
    made: tokio::sync::OnceCell<Made>,
}

// What a page of cross-seeds is read for.
weaver_server_api_core::selected_field::selected_fields! {
    CrossSeedPageField of "CrossSeedPage" {
        Items => "items",
    }
}

impl CrossSeedPageGql {
    pub fn of(
        ctx: &Context<'_>,
        source: u64,
        first: Option<u32>,
        after: Option<&str>,
    ) -> Result<Self> {
        let field = CrossSeedPageField::Items.within(&ctx.look_ahead());
        refuse_detail_only(&field, "crossSeeds")?;
        let after = after
            .map(|cursor| {
                let [job_id] = cursor_parts(cursor, MADE_CURSOR)?;
                job_id.parse().map(JobId).map_err(|_| bad_cursor())
            })
            .transpose()?;
        Ok(Self {
            source: JobId(source),
            after,
            limit: page_limit(first),
            shown: shown_of(&field),
            made: tokio::sync::OnceCell::new(),
        })
    }

    // One torrent past the page is read to know whether there is a next.
    async fn made(&self, ctx: &Context<'_>) -> Result<&Made> {
        self.made
            .get_or_try_init(|| async {
                let service = service(ctx)?;
                if self.limit == 0 {
                    return Ok(Made {
                        items: Vec::new(),
                        next_cursor: None,
                    });
                }
                let mut ids = service
                    .cross_seeds_of(self.source, self.after, self.limit + 1)
                    .await
                    .map_err(state_error)?;
                let more = ids.len() > self.limit;
                ids.truncate(self.limit);
                let next_cursor = ids
                    .last()
                    .filter(|_| more)
                    .map(|last| URL_SAFE_NO_PAD.encode(format!("{MADE_CURSOR}:{}", last.0)));
                let items = service
                    .views_of(ids, self.shown)
                    .await
                    .into_iter()
                    .map(|(view, one_file)| TorrentGql::of(view, one_file))
                    .collect();
                Ok(Made { items, next_cursor })
            })
            .await
    }
}

/// One page of the cross-seeds made from a torrent's files.
#[Object(name = "CrossSeedPage")]
impl CrossSeedPageGql {
    /// The page's torrents, by job id.
    async fn items(&self, ctx: &Context<'_>) -> Result<Vec<TorrentGql>> {
        let mut items = self.made(ctx).await?.items.clone();
        MagnetShare::share(&mut items, &ctx.look_ahead());
        Ok(items)
    }

    /// The `after` of the next page; null on the last.
    async fn next_cursor(&self, ctx: &Context<'_>) -> Result<Option<&str>> {
        Ok(self.made(ctx).await?.next_cursor.as_deref())
    }

    /// How many there are in all: counted only when selected.
    async fn total_count(&self, ctx: &Context<'_>) -> Result<u64> {
        service(ctx)?
            .count_cross_seeds_of(self.source)
            .await
            .map_err(state_error)
    }
}
