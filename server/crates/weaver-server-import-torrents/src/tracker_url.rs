// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::fmt;

/// A tracker or web seed URL as qBittorrent saved it. It may carry a passkey,
/// so `Debug` shows its scheme, host and port only and there is no `Display`.
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct TrackerUrl(String);

impl TrackerUrl {
    pub(crate) fn new(text: &str) -> Self {
        Self(text.to_owned())
    }

    /// The whole URL, its passkey included: for adding the torrent, never
    /// for a log, an error or an event.
    pub fn full_url(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for TrackerUrl {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match Origin::of(&self.0) {
            Some(origin) => write!(f, "TrackerUrl({origin})"),
            None => f.write_str("TrackerUrl(unreadable)"),
        }
    }
}

struct Origin {
    scheme: String,
    host: String,
    port: Option<u16>,
}

impl Origin {
    /// None unless the text itself names a host after `scheme://`: a parser
    /// takes the first part of a path for the host of `http:///path` or
    /// `http:path`.
    fn of(text: &str) -> Option<Self> {
        let (scheme, rest) = text.split_once("://")?;
        if rest.starts_with(['/', '\\']) {
            return None;
        }
        let url = url::Url::parse(text).ok()?;
        if !url.scheme().eq_ignore_ascii_case(scheme) {
            return None;
        }
        Some(Self {
            scheme: url.scheme().to_owned(),
            host: url.host_str()?.to_owned(),
            port: url.port(),
        })
    }
}

impl fmt::Display for Origin {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}://{}", self.scheme, self.host)?;
        match self.port {
            Some(port) => write!(f, ":{port}"),
            None => Ok(()),
        }
    }
}
