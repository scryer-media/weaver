// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Where what a page of a site names is found through Weaver.

use url::Url;
use url::form_urlencoded::{byte_serialize, parse};
use weaver_server_core::proxies::browsing_proxy::site_host;

// The first part of a path that leaves the framed site for another. No site's
// own page is reached under it.
pub(super) const LEAVE: &str = ".weaver-leave";
// And the first part of one that gives Weaver the magnet link in its query,
// where nothing between the browser and Weaver reads it.
pub(super) const ADD: &str = ".weaver-add";
// And the first part of what Weaver has a page of a site load for its colours.
pub(super) const COLORS: &str = ".weaver-colors";
// And the first part of one shown in a frame within a page. It is taken off
// before a site is asked, so that no site is ever told of it.
const FRAME: &str = ".weaver-frame";
// The most bytes of a magnet link as its address here has it. An address
// longer than 64 KiB is read by no server.
const MAX_LINK_BYTES: usize = 32 * 1024;
// What an address that leads off I2P becomes.
pub(super) const BLOCKED: &str = "about:blank#blocked";

// The magnet link in the query of an address that has one, as
// [`Address::map`] writes it.
pub(super) fn link(query: &str) -> Option<String> {
    let (link, _) = parse(query.as_bytes()).next()?;
    Some(link.into_owned())
}

// Which frame a page is shown in.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Place {
    // The site's own, in Weaver's page.
    Site,
    // One within a page of the site. Where it goes stays there.
    Within,
}

// `path`, as asked for here, as the site has it, and where it is shown.
pub(super) fn unmarked(path: &str) -> (&str, Place) {
    let mut path = path;
    let mut place = Place::Site;
    while let Some(rest) = path
        .strip_prefix('/')
        .and_then(|own| own.strip_prefix(FRAME))
        .filter(|rest| rest.is_empty() || rest.starts_with('/'))
    {
        path = if rest.is_empty() { "/" } else { rest };
        place = Place::Within;
    }
    (path, place)
}

// What a page does with an address it names.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Use {
    // The page shows or runs it.
    Load,
    // The page shows it in a frame of its own.
    Frame,
    // The operator is taken there: a link, a form or a redirect.
    Go,
}

// A page of a site, and where that site is found through Weaver.
#[derive(Clone)]
pub(super) struct Address {
    // `/i2p/site/{pass}/{host}` beneath Weaver's base URL.
    root: String,
    host: String,
    page: Url,
    place: Place,
}

impl Address {
    // `path` is the page's own, with its query.
    pub(super) fn new(
        base_url: &str,
        pass: &str,
        host: &str,
        path: &str,
        place: Place,
    ) -> Option<Self> {
        Some(Self {
            root: format!("{base_url}/i2p/site/{pass}/{host}"),
            host: host.to_owned(),
            page: Url::parse(&format!("http://{host}{path}")).ok()?,
            place,
        })
    }

    pub(super) fn root(&self) -> &str {
        &self.root
    }

    // The site's own address, as a page of it would send it.
    pub(super) fn origin(&self) -> String {
        format!("http://{}", self.host)
    }

    // What `given` becomes, or none where it stays as it is: it names a place
    // on the page itself, or carries what it names.
    pub(super) fn map(&self, given: &str, usage: Use) -> Option<String> {
        let given = given.trim_matches(|c: char| c.is_ascii_control() || c == ' ');
        if given.is_empty() || given.starts_with('#') {
            return None;
        }
        let Ok(url) = self.page.join(given) else {
            return Some(BLOCKED.to_owned());
        };
        match url.scheme() {
            "http" => Some(
                self.within(&url, usage)
                    .unwrap_or_else(|| BLOCKED.to_owned()),
            ),
            "magnet" => Some(
                self.adding(&url, usage)
                    .unwrap_or_else(|| BLOCKED.to_owned()),
            ),
            "data" | "blob" | "about" | "javascript" => None,
            _ => Some(BLOCKED.to_owned()),
        }
    }

    // Where the magnet link `url` is given to Weaver.
    fn adding(&self, url: &Url, usage: Use) -> Option<String> {
        match usage {
            Use::Load | Use::Frame => None,
            Use::Go => {
                let link: String = byte_serialize(url.as_str().as_bytes()).collect();
                (link.len() <= MAX_LINK_BYTES).then(|| format!("{}/{ADD}?{link}", self.root))
            }
        }
    }

    // Another site's pages have a pass of their own, so a link goes there by
    // way of the web, and nothing of it is loaded into this one.
    fn within(&self, url: &Url, usage: Use) -> Option<String> {
        if url.port().is_some() {
            return None;
        }
        let host = site_host(url.host_str()?)?;
        let mut mapped = self.root.clone();
        if host != self.host {
            match usage {
                Use::Load | Use::Frame => return None,
                Use::Go => {
                    mapped.push('/');
                    mapped.push_str(LEAVE);
                    mapped.push('/');
                    mapped.push_str(&host);
                }
            }
        } else {
            match (usage, self.place) {
                (Use::Load, _) | (Use::Go, Place::Site) => {}
                (Use::Frame, _) | (Use::Go, Place::Within) => {
                    mapped.push('/');
                    mapped.push_str(FRAME);
                }
            }
        }
        mapped.push_str(url.path());
        for (mark, part) in [('?', url.query()), ('#', url.fragment())] {
            if let Some(part) = part {
                mapped.push(mark);
                mapped.push_str(part);
            }
        }
        // A query and a fragment keep these, and a style sheet reads them as
        // the start of an escape.
        Some(mapped.replace('\\', "%5C"))
    }

    // The path and query of what `given` names on the site itself, or none
    // where it is not the site's.
    pub(super) fn own_path(&self, given: &str) -> Option<String> {
        let mapped = self.map(given, Use::Load)?;
        let own = mapped.strip_prefix(&self.root)?;
        let (own, _) = own.split_once('#').unwrap_or((own, ""));
        Some(own.to_owned())
    }

    // Whether `given` leads somewhere that is not shown.
    pub(super) fn blocks(&self, given: &str, usage: Use) -> bool {
        self.map(given, usage).as_deref() == Some(BLOCKED)
    }

    // `Refresh`, as a header or in a page: seconds, then where to. It is read
    // as a browser reads it, to which a blank alone parts the two, and is
    // written one way whatever it was.
    pub(super) fn refresh(&self, given: &str) -> String {
        let blank = |c: char| c.is_ascii_whitespace();
        let given = given.trim_start_matches(blank);
        let end = given.find(|c: char| blank(c) || matches!(c, ';' | ','));
        let (wait, to) = given.split_at(end.unwrap_or(given.len()));
        let to = to.trim_start_matches(blank);
        let to = to.strip_prefix([';', ',']).unwrap_or(to);
        let to = to.trim_matches(blank);
        let named = to
            .split_once('=')
            .filter(|(name, _)| name.trim_end_matches(blank).eq_ignore_ascii_case("url"));
        let to = named.map_or(to, |(_, to)| to.trim_start_matches(blank));
        // What follows the closing quote is not read.
        let to = ['"', '\'']
            .into_iter()
            .find_map(|quote| to.strip_prefix(quote)?.split(quote).next())
            .unwrap_or(to);
        if to.is_empty() {
            return wait.to_owned();
        }
        let mapped = self.map(to, Use::Go);
        format!("{wait}; url={}", mapped.as_deref().unwrap_or(to))
    }

    // Each candidate of a `srcset`: an address, then what it is for.
    pub(super) fn srcset(&self, given: &str) -> String {
        let mut mapped = Vec::new();
        let mut rest = given;
        loop {
            rest = rest.trim_start_matches(|c: char| c.is_ascii_whitespace() || c == ',');
            if rest.is_empty() {
                return mapped.join(", ");
            }
            let end = rest.find(|c: char| c.is_ascii_whitespace());
            let (address, after) = rest.split_at(end.unwrap_or(rest.len()));
            // An address that ends in a comma has nothing after it.
            let (address, descriptor, after) = match address.trim_end_matches(',') {
                bare if bare.len() < address.len() => (bare, "", after),
                _ => {
                    let (descriptor, after) = after.split_once(',').unwrap_or((after, ""));
                    (address, descriptor.trim(), after)
                }
            };
            let to = self.map(address, Use::Load);
            let to = to.as_deref().unwrap_or(address);
            mapped.push(if descriptor.is_empty() {
                to.to_owned()
            } else {
                format!("{to} {descriptor}")
            });
            rest = after;
        }
    }
}
