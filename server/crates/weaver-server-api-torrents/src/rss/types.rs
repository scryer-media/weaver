// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use graphql_turbo::InputObject;
use weaver_server_api_types::jobs::types::MetadataInput;

#[derive(Debug, InputObject)]
pub struct RssFeedInput {
    /// The feed script jobs that rewrite this feed, in the order they
    /// run. Omission keeps the ones already attached.
    #[graphql(name = "scriptInstanceIds")]
    pub scripts: Option<Vec<String>>,
    pub routing: Option<weaver_server_api_types::proxies::RoutingPolicyInput>,
    pub route: Option<weaver_server_api_types::networking::RouteInput>,
    pub name: String,
    /// Its path and its query may hold `{secret:NAME}`, which stands for the
    /// named secret and is sent escaped.
    pub url: String,
    #[graphql(default = true)]
    pub enabled: bool,
    pub poll_interval_secs: Option<u32>,
    pub username: Option<String>,
    /// On an update, the password is kept when neither this nor
    /// `passwordSecretId` is given. An empty one leaves the feed none, typed
    /// or linked.
    pub password: Option<String>,
    /// The named secret that is the password, in place of one that was typed.
    /// It goes before `password`.
    pub password_secret_id: Option<String>,
    pub default_category: Option<String>,
    pub default_metadata: Option<Vec<MetadataInput>>,
}
