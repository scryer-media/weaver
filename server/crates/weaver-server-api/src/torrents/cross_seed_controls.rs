// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// What the operator left out of cross-seeding, and a search for cross-seeds
// asked for now.

use graphql_turbo::{Context, Enum, ErrorExtensions, InputObject, Object, Result, SimpleObject};
use weaver_server_core::Database;
use weaver_server_core::jobs::ids::JobId;
use weaver_server_core::rss::SearchNow;
use weaver_server_core::settings::SharedConfig;
use weaver_server_core::tags::clean_tags;
use weaver_server_core::torrents::exclusions::{CrossSeedExclusions, ExclusionFault, Exclusions};

use crate::auth::{AdminGuard, ControlGuard, ReadGuard, graphql_error, invalid_input};
use crate::observability::{spawn_blocking_with, state_error};
use crate::refusal_code::RefusalCode;
use crate::rss::RssService;

// Why exclusions are refused with `INVALID_INPUT`, given under `reason`.
crate::wire_word::wire_words! {
    ExclusionReason {
        TooMany => "TOO_MANY_EXCLUSIONS",
        CategoryUnknown => "CATEGORY_UNKNOWN",
        TagUnknown => "TAG_UNKNOWN",
    }
}

// Refuses, with cross-seeding off or in a build without it, what sets it up.
pub(crate) async fn require_cross_seeding(ctx: &Context<'_>) -> Result<()> {
    let config = ctx.data::<SharedConfig>()?.read().await;
    config.torrent.cross_seeding.required().map_err(not_on)
}

// Refuses, with cross-seeding off or in a build without it or without search
// sources, what sets up a search source.
pub(crate) async fn require_search_sources(ctx: &Context<'_>) -> Result<()> {
    let config = ctx.data::<SharedConfig>()?.read().await;
    config.torrent.may_search().map_err(not_on)
}

// What of a build is left out, worded as it stands.
pub(crate) fn left_out(refused: impl std::error::Error) -> graphql_turbo::Error {
    graphql_error(RefusalCode::NotInBuild, refused.to_string())
}

// Why nothing of cross-seeding, or of the search for them, is done: each cause
// by its own code.
pub(crate) fn not_on(
    refused: impl std::error::Error + Copy + Into<RefusalCode>,
) -> graphql_turbo::Error {
    graphql_error(refused.into(), refused.to_string())
}

fn refusal(fault: ExclusionFault) -> graphql_turbo::Error {
    let reason = match fault {
        ExclusionFault::TooMany => ExclusionReason::TooMany,
        ExclusionFault::UnknownCategory => ExclusionReason::CategoryUnknown,
        ExclusionFault::UnknownTag => ExclusionReason::TagUnknown,
    };
    invalid_input(fault.to_string()).extend_with(|_, extensions| extensions.set("reason", reason))
}

/// What is left out of cross-seeding: a torrent in one of the categories or
/// with one of the tags, and a finished Usenet job in one of the categories,
/// is never a source of a cross-seed and is never searched for.
#[derive(Clone, Debug, SimpleObject)]
#[graphql(name = "CrossSeedExclusions")]
pub struct CrossSeedExclusionsGql {
    /// The ids of the categories, in order.
    pub category_ids: Vec<u32>,
    /// The tags, in order.
    pub tags: Vec<String>,
}

impl From<Exclusions> for CrossSeedExclusionsGql {
    fn from(exclusions: Exclusions) -> Self {
        Self {
            category_ids: exclusions.categories.into_iter().collect(),
            tags: exclusions.tags.into_iter().collect(),
        }
    }
}

/// The categories and the tags to leave out of cross-seeding, in place of
/// those left out before: at most 1000 of each.
#[derive(Clone, Debug, InputObject)]
pub struct CrossSeedExclusionsInput {
    pub category_ids: Vec<u32>,
    pub tags: Vec<String>,
}

/// What came of asking that cross-seeds be searched for now.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(name = "CrossSeedSearchNow")]
pub enum CrossSeedSearchNowGql {
    /// A sweep of the search sources begins, or one is under way. Each source
    /// is asked no more often than it is otherwise, nothing while it is
    /// snoozed, and not for what was searched for on it within three days.
    Started,
    /// The `crossSeedSearch` setting is off.
    SearchOff,
    /// Torrents take no new ones.
    TorrentsOff,
    /// No search source is enabled.
    NoSource,
    /// The job is none that is searched for: it is not finished, is a
    /// cross-seed itself, is left out, or is not here.
    NotSearchedFor,
    /// The job was searched for within three days, or for two weeks, on every
    /// source.
    NotDue,
    /// This build has no cross-seeding, or no search sources.
    NotInBuild,
    /// The `crossSeedEnabled` setting is off.
    CrossSeedingOff,
}

impl From<SearchNow> for CrossSeedSearchNowGql {
    fn from(came: SearchNow) -> Self {
        match came {
            SearchNow::Started => Self::Started,
            SearchNow::Off => Self::SearchOff,
            SearchNow::TorrentsOff => Self::TorrentsOff,
            SearchNow::NoSource => Self::NoSource,
            SearchNow::NotSearchedFor => Self::NotSearchedFor,
            SearchNow::NotDue => Self::NotDue,
            SearchNow::NotInBuild => Self::NotInBuild,
            SearchNow::CrossSeedingOff => Self::CrossSeedingOff,
        }
    }
}

#[derive(Default)]
pub struct CrossSeedControlsQuery;

#[Object]
impl CrossSeedControlsQuery {
    /// What is left out of cross-seeding.
    #[graphql(guard = "ReadGuard")]
    async fn cross_seed_exclusions(&self, ctx: &Context<'_>) -> Result<CrossSeedExclusionsGql> {
        let db = ctx.data::<Database>()?.clone();
        spawn_blocking_with(move || db.cross_seed_exclusions(), state_error)
            .await
            .map(Into::into)
    }
}

#[derive(Default)]
pub struct CrossSeedControlsMutation;

#[Object]
impl CrossSeedControlsMutation {
    /// Set what is left out of cross-seeding. Cross-seeds made before stay. It
    /// is refused while cross-seeding is off (`CROSS_SEEDING_OFF`) and in a
    /// build without it (`NOT_IN_BUILD`).
    #[graphql(guard = "AdminGuard")]
    async fn set_cross_seed_exclusions(
        &self,
        ctx: &Context<'_>,
        input: CrossSeedExclusionsInput,
    ) -> Result<CrossSeedExclusionsGql> {
        require_cross_seeding(ctx).await?;
        let exclusions = Exclusions {
            categories: input.category_ids.into_iter().collect(),
            tags: clean_tags(input.tags.iter().map(String::as_str))
                .into_iter()
                .collect(),
        };
        let db = ctx.data::<Database>()?.clone();
        let kept = exclusions.clone();
        spawn_blocking_with(move || db.set_cross_seed_exclusions(kept), state_error)
            .await?
            .map_err(refusal)?;
        Ok(exclusions.into())
    }

    /// Search the sources for cross-seeds now, not when the next sweep is
    /// due. With `jobId`, the id of a torrent or of a finished Usenet job, that
    /// one is searched for before the others.
    #[graphql(guard = "ControlGuard")]
    async fn search_cross_seeds_now(
        &self,
        ctx: &Context<'_>,
        job_id: Option<u64>,
    ) -> Result<CrossSeedSearchNowGql> {
        ctx.data::<RssService>()?
            .search_cross_seeds_now(job_id.map(JobId))
            .await
            .map(Into::into)
            .map_err(state_error)
    }
}
