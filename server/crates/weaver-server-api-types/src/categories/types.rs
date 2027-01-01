// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use crate::settings::types::{
    LeafGql, LeafInput, SeedingPolicyInput, SeedingPolicySettings, TorrentContentLayoutGql,
};
use graphql_turbo::{InputObject, MaybeUndefined, SimpleObject};
use weaver_server_api_core::refusal_code::RefusalCode;

#[derive(Debug, Clone, SimpleObject)]
pub struct Category {
    pub id: u32,
    pub name: String,
    pub dest_dir: Option<String>,
    pub aliases: String,
    // This category's own seeding policy; its unset goals fall through to the
    // global policy.
    pub seeding: Option<SeedingPolicySettings>,
    pub torrent_route: bool,
    // Whether the category's torrents have their archives extracted; absent
    // inherits.
    pub unpack: Option<bool>,
    /// The upload cap its torrents take in place of the global one.
    pub upload_cap: LeafGql<u64>,
    /// How its torrents' files are laid out when their add does not say;
    /// null inherits the global layout.
    pub content_layout: Option<TorrentContentLayoutGql>,
    /// The folder its torrents download in when their add names none: an
    /// absolute path as it is, a relative one under the global incomplete
    /// folder, and empty for a folder named for the category there; null
    /// when it has none of its own.
    pub incomplete_dir: Option<String>,
    /// Whether its torrents download in no incomplete folder, whatever the
    /// global one; it wins over a folder.
    pub incomplete_off: bool,
    /// Where its finished Usenet jobs are sent; null keeps them on this
    /// machine.
    pub share_dest: Option<ShareDestinationGql>,
}

/// A folder on a saved SMB share.
#[derive(Debug, Clone, SimpleObject)]
#[graphql(name = "ShareDestination")]
pub struct ShareDestinationGql {
    pub share_id: u32,
    /// Relative to the share and "/"-separated; empty is the share's root.
    pub folder: String,
}

#[derive(Debug, Clone, InputObject)]
pub struct ShareDestinationInput {
    pub share_id: u32,
    /// Relative to the share and "/"-separated; empty is the share's root.
    #[graphql(default)]
    pub folder: String,
}

impl From<&weaver_server_core::categories::CategoryConfig> for Category {
    fn from(c: &weaver_server_core::categories::CategoryConfig) -> Self {
        Self {
            id: c.id,
            name: c.name.clone(),
            dest_dir: c.dest_dir.clone(),
            aliases: c.aliases.clone(),
            seeding: c.seeding.map(Into::into),
            torrent_route: c.torrent_route,
            unpack: c.unpack,
            upload_cap: LeafGql::of(c.upload_cap),
            content_layout: c.content_layout.map(Into::into),
            incomplete_dir: c.incomplete.dir().map(str::to_owned),
            incomplete_off: c.incomplete.is_off(),
            share_dest: c.share_dest.as_ref().map(|dest| ShareDestinationGql {
                share_id: dest.share_id,
                folder: dest.folder.clone(),
            }),
        }
    }
}

#[derive(Debug, Default, InputObject)]
pub struct CategoryInput {
    pub name: String,
    pub dest_dir: Option<String>,
    #[graphql(default)]
    pub aliases: String,
    // Left out keeps the category's policy; null removes it.
    pub seeding: MaybeUndefined<SeedingPolicyInput>,
    pub torrent_route: Option<bool>,
    // Left out keeps the category's value; null makes it inherit.
    pub unpack: MaybeUndefined<bool>,
    /// Left out keeps the category's cap.
    pub upload_cap: Option<LeafInput<u64>>,
    /// Left out keeps the category's layout; null makes it inherit.
    pub content_layout: MaybeUndefined<TorrentContentLayoutGql>,
    /// An absolute path, a path under the global incomplete folder, or
    /// empty for a folder named for the category there. Left out keeps the
    /// category's folder; null makes it inherit.
    pub incomplete_dir: MaybeUndefined<String>,
    /// Whether its torrents download in no incomplete folder. Left out
    /// keeps the category's choice; true wins over a folder.
    pub incomplete_off: Option<bool>,
    /// Left out keeps where the category's jobs are sent; null keeps them on
    /// this machine.
    pub share_dest: MaybeUndefined<ShareDestinationInput>,
}

/// The torrent settings a category input leaves on its category.
pub struct CategoryTorrentFields {
    pub seeding: Option<weaver_server_core::settings::SeedingPolicy>,
    pub torrent_route: bool,
    pub unpack: Option<bool>,
    pub upload_cap: weaver_server_core::settings::Leaf<u64>,
    pub content_layout: Option<weaver_server_core::settings::model::ContentLayout>,
    pub incomplete: weaver_server_core::categories::IncompleteFolder,
}

impl CategoryInput {
    // The torrent settings this input leaves on the category `name` that
    // had `current`.
    pub fn torrent_fields(
        &self,
        name: &str,
        current: Option<&weaver_server_core::categories::CategoryConfig>,
    ) -> graphql_turbo::Result<CategoryTorrentFields> {
        let seeding = match self.seeding {
            MaybeUndefined::Undefined => current.and_then(|category| category.seeding),
            MaybeUndefined::Null => None,
            MaybeUndefined::Value(policy) => {
                weaver_server_core::settings::SeedingPolicy::kept(Some(policy.into_policy()?))
            }
        };
        let torrent_route = self
            .torrent_route
            .unwrap_or_else(|| current.is_some_and(|category| category.torrent_route));
        let unpack = match self.unpack {
            MaybeUndefined::Undefined => current.and_then(|category| category.unpack),
            MaybeUndefined::Null => None,
            MaybeUndefined::Value(unpack) => Some(unpack),
        };
        let upload_cap = match self.upload_cap {
            None => current.map_or_else(Default::default, |category| category.upload_cap),
            Some(cap) => cap.into_leaf()?,
        };
        let content_layout = match self.content_layout {
            MaybeUndefined::Undefined => current.and_then(|category| category.content_layout),
            MaybeUndefined::Null => None,
            MaybeUndefined::Value(layout) => Some(layout.into()),
        };
        if let MaybeUndefined::Value(dir) = &self.incomplete_dir {
            weaver_server_core::settings::folders::take_folder_here(
                dir.trim(),
                current.and_then(|category| category.incomplete.dir()),
            )
            .map_err(|refused| {
                weaver_server_api_core::auth::graphql_error(
                    weaver_server_api_core::refusal_code::RefusalCode::InvalidInput,
                    refused.to_string(),
                )
            })?;
        }
        let incomplete_dir = match &self.incomplete_dir {
            MaybeUndefined::Undefined => {
                current.and_then(|category| category.incomplete.dir().map(str::to_owned))
            }
            MaybeUndefined::Null => None,
            MaybeUndefined::Value(dir) => Some(dir.trim().to_owned()),
        };
        let incomplete_off = self
            .incomplete_off
            .unwrap_or_else(|| current.is_some_and(|category| category.incomplete.is_off()));
        let incomplete = weaver_server_core::categories::IncompleteFolder::stored(
            incomplete_dir,
            incomplete_off,
        );
        incomplete.check(name).map_err(|error| {
            weaver_server_api_core::auth::graphql_error(
                RefusalCode::InvalidInput,
                error.to_string(),
            )
        })?;
        Ok(CategoryTorrentFields {
            seeding,
            torrent_route,
            unpack,
            upload_cap,
            content_layout,
            incomplete,
        })
    }
}
