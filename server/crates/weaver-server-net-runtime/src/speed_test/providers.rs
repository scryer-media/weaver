// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::fmt::{self, Display, Formatter};

use super::failure::SpeedTestFailure;
use super::http::{CappedFault, HttpLeg, HttpOptions, read_capped, routed_get};
pub use weaver_server_speedtest::speed_test::providers::*;

const DISCOVERY_LIMIT: usize = 4 * 1024 * 1024;

// What is fetched from fast.com on the way to its targets.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FastComPart {
    Page,
    Script,
    Targets,
}

impl Display for FastComPart {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Page => "page",
            Self::Script => "script",
            Self::Targets => "targets",
        })
    }
}

// Why fast.com's targets were not found.
#[derive(Debug)]
pub enum DiscoverFault {
    Fetch(FastComPart, SpeedTestFailure),
    Body(FastComPart, CappedFault),
    Answer(FastComAnswerFault),
}

impl Display for DiscoverFault {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::Fetch(part, error) => write!(f, "fetching the fast.com {part} failed: {error}"),
            Self::Body(part, error) => write!(f, "fetching the fast.com {part} failed: {error}"),
            Self::Answer(fault) => fault.fmt(f),
        }
    }
}

impl std::error::Error for DiscoverFault {}

impl From<FastComAnswerFault> for DiscoverFault {
    fn from(fault: FastComAnswerFault) -> Self {
        Self::Answer(fault)
    }
}

// Find fast.com's targets through one leg: its page, the app script the
// page loads, then the targets for the token that script carries.
pub async fn discover_fast_com(
    leg: &HttpLeg,
    options: &HttpOptions,
    page: &reqwest::Url,
    api: &reqwest::Url,
) -> Result<Endpoints, DiscoverFault> {
    let fetch = |url: reqwest::Url, part: FastComPart| async move {
        let routed = routed_get(leg, &url, options)
            .await
            .map_err(|error| DiscoverFault::Fetch(part, error))?;
        read_capped(routed, DISCOVERY_LIMIT)
            .await
            .map_err(|error| DiscoverFault::Body(part, error))
    };
    let html = fetch(page.clone(), FastComPart::Page).await?;
    let script = fast_com_script(page, &String::from_utf8_lossy(&html))?;
    let script = fetch(script, FastComPart::Script).await?;
    let token = fast_com_token(&String::from_utf8_lossy(&script))?;
    let answer = fetch(fast_com_api_url(api, &token), FastComPart::Targets).await?;
    Ok(fast_com_endpoints(&answer)?)
}

#[cfg(test)]
#[path = "providers_live.rs"]
mod live;
