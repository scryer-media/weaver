// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Proving the engine types Send and Sync goes deeper than the default limit.
#![recursion_limit = "256"]

pub mod network_reason;
pub mod networking;
pub mod proxies;
pub mod resolve;

pub mod auth {
    pub mod types;
}

pub mod categories {
    pub mod types;
}

pub mod history {
    pub mod types;
}

pub mod jobs {
    pub mod types;
}

pub mod post_processing {
    pub mod types;
}

pub mod rss {
    pub mod types;
}

pub mod servers {
    pub mod types;
}

pub mod settings {
    pub mod types;
}

pub mod system {
    pub mod types;
}

pub mod torrents {
    pub mod cross_seed;
    pub mod search_sources;
    pub mod types;
}
